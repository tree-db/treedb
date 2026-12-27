package db

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"treedb.dev/internal/lifecycle"
	"unsafe"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/bulk"
	"treedb.dev/internal/collectionwal"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/lockfile"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/outerleaf"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/template"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

const defaultValueLogRewriteSegmentBytes = 128 << 20

const (
	// defaultRewriteLaneID is the primary dedicated rewrite lane reserved
	// below SystemValueLogLaneID (254) and rewriteLeafLogLaneID (255).
	defaultRewriteLaneID uint32 = SystemValueLogLaneID - 1
	// defaultRewriteCoalesceMaxSegmentBytes bounds which sealed rewrite-lane
	// segments qualify as small enough to coalesce across incremental online
	// rewrite cycles (also capped at half the effective target segment size).
	defaultRewriteCoalesceMaxSegmentBytes int64 = 8 << 20
	// rewriteCoalesceMinCount requires at least two small rewrite-lane
	// segments before coalescing so a single segment never self-rewrites.
	rewriteCoalesceMinCount = 2
	// rewriteCoalesceStandaloneCount bounds how many small sealed
	// rewrite-lane segments may sit uncoalesced even under skewed sizes.
	rewriteCoalesceStandaloneCount = 4
	// rewriteCoalesceMinPeerRatioDenom requires smaller peers' combined live
	// bytes to be at least 1/4 of a candidate's live bytes (unless the
	// standalone count cap is reached) to avoid O(N^2) rewrite amplification.
	rewriteCoalesceMinPeerRatioDenom = 4

	// Adaptive value_vlog segment-size bounds derived from the Phase 1
	// 3-scale U-curve benchmark (#968: 256 MiB / 1.5 GiB / 4.0 GiB on main
	// >= 21869ef1 with #963 active):
	// - Small DBs (<= 512 MiB) stay at 8 MiB target / 4 MiB lane-0 coalesce
	//   ceiling to keep mixed-TTL GC write amplification tight (~2.37x vs
	//   3.09-7.76x at 32-64 MiB).
	// - Multi-GiB DBs scale target linearly as totalBytes / sealedMmapCap
	//   toward 64 MiB (32 MiB coalesce ceiling), eliminating 3.2-3.5x open/FD
	//   overhead and peaking warm scan (1,655 MB/s) while keeping GC WA ~2.42x
	//   (vs 4.78x at 256 MiB).
	adaptiveVlogMinTargetBytes     int64 = 8 << 20
	adaptiveVlogMaxTargetBytes     int64 = 64 << 20
	adaptiveVlogMinSealedTargetCnt       = 16
	adaptiveVlogMaxSealedTargetCnt       = 256
)

func adaptiveVlogTargetSegmentCount() int {
	n := valuelog.MaxMappedSealedSegments
	if n <= 0 {
		n = 64
	}
	if n < adaptiveVlogMinSealedTargetCnt {
		return adaptiveVlogMinSealedTargetCnt
	}
	if n > adaptiveVlogMaxSealedTargetCnt {
		return adaptiveVlogMaxSealedTargetCnt
	}
	return n
}

// AdaptiveValueLogTargetSegmentBytes computes the self-tuning consolidation
// target segment size for a value_vlog directory given its total bytes and the
// active sealed-mmap segment count cap (valuelog.MaxMappedSealedSegments).
func AdaptiveValueLogTargetSegmentBytes(totalBytes int64) int64 {
	if totalBytes <= 0 {
		return adaptiveVlogMinTargetBytes
	}
	target := totalBytes / int64(adaptiveVlogTargetSegmentCount())
	if target < adaptiveVlogMinTargetBytes {
		return adaptiveVlogMinTargetBytes
	}
	if target > adaptiveVlogMaxTargetBytes {
		return adaptiveVlogMaxTargetBytes
	}
	return target
}

func adaptiveVlogCompactFullSegmentThreshold() int {
	target := adaptiveVlogTargetSegmentCount()
	return target + target/2
}

func adaptiveValueLogCoalesceMaxBytesWithMinSegs(totalBytes int64, totalSegCount, minSegCount int, baselineMaxBytes, explicitTargetBytes int64) int64 {
	maxBytes := baselineMaxBytes
	if minSegCount <= 0 {
		minSegCount = adaptiveVlogTargetSegmentCount()
	}
	if totalSegCount > minSegCount && totalBytes > 0 {
		if scaledHalf := AdaptiveValueLogTargetSegmentBytes(totalBytes) / 2; scaledHalf > maxBytes {
			maxBytes = scaledHalf
		}
	}
	if explicitTargetBytes > 0 {
		if half := explicitTargetBytes / 2; half < maxBytes {
			maxBytes = half
		}
	}
	return maxBytes
}

// AdaptiveValueLogCoalesceMaxBytes returns the small-segment consolidation
// ceiling given the current value_vlog footprint, segment count, baseline
// ceiling (e.g. 4 MiB for lane 0 or 8 MiB for rewrite lanes), and any explicit
// target segment cap. Scaling above baselineMaxBytes activates only when
// totalSegCount exceeds the engine's sealed-mmap target count, avoiding
// unnecessary rewrite churn on already-consolidated databases.
func AdaptiveValueLogCoalesceMaxBytes(totalBytes int64, totalSegCount int, baselineMaxBytes, explicitTargetBytes int64) int64 {
	return adaptiveValueLogCoalesceMaxBytesWithMinSegs(
		totalBytes,
		totalSegCount,
		adaptiveVlogTargetSegmentCount(),
		baselineMaxBytes,
		explicitTargetBytes,
	)
}

func vlogInventoryBytesAndCountCtx(ctx context.Context, files map[uint32]*valuelog.File, knownSizes map[uint32]int64, bestEffort bool) (totalBytes int64, totalSegs int, err error) {
	for id, f := range files {
		if ctx != nil && knownSizes == nil && !bestEffort {
			if err = ctx.Err(); err != nil {
				return 0, 0, err
			}
		}
		if f == nil || f.IsRemote() {
			continue
		}
		var sz int64
		if knownSizes != nil {
			if ksz, ok := knownSizes[id]; ok {
				sz = ksz
			} else if bestEffort {
				sz = f.SizeBestEffort()
			} else {
				sz = fileSize(f)
			}
		} else if bestEffort {
			sz = f.SizeBestEffort()
		} else {
			sz = fileSize(f)
		}
		if sz <= 0 {
			continue
		}
		totalBytes += sz
		totalSegs++
	}
	return totalBytes, totalSegs, nil
}

func isFollowUpCoalesceOnlyOptions(opts ValueLogRewriteOnlineOptions, minStaleBytes int64) bool {
	return opts.AllowSmallPrimarySegmentConsolidation && opts.consolidateSmallPrimarySegmentsMaxBytes == 0 && minStaleBytes == math.MaxInt64
}

func clampFollowUpCoalesceTargetBytes(baseTargetBytes, totalVlogBytes int64) int64 {
	if totalVlogBytes <= 0 {
		return baseTargetBytes
	}
	adaptiveTarget := AdaptiveValueLogTargetSegmentBytes(totalVlogBytes)
	if baseTargetBytes <= 0 || adaptiveTarget < baseTargetBytes {
		return adaptiveTarget
	}
	return baseTargetBytes
}

const rewriteDictMinPayloadBytes = 32 << 10
const rewriteDictBatchMaxK = 64
const rewriteBlockBatchMaxK = valuelog.MaxFrameK

// Keep rewritten leaf-log frames aligned with leafGenerationPackDefaultLeafFrameK (32)
// so packed leaf generations exploit cross-leaf ZSTD compression (128 KiB raw) while
// staying well within GroupedFrameCache's 1 MiB max-raw ceiling.
const rewriteLeafLogBatchMaxK = 32
const rewriteBlockBatchMaxRawBytes = 4 << 20

// Cap ZSTD rewrite block batches at 256 KiB raw bytes (matching
// blockZstdSmallMaxBytes) to stay well below groupedFrameCache's 1 MiB
// max-raw ceiling and avoid point-read amplification on upgraded segments.
const rewriteBlockBatchZSTDMaxRawBytes = 256 << 10
const rewriteReadScratchMaxCap = 1 << 20 // 1MiB cap to avoid retaining oversized decode buffers
const rewriteKeyArenaMaxCap = 1 << 20    // 1MiB cap to avoid retaining oversized key arenas

var rewriteRIDStartScanner = nextRewriteRIDStart
var rewriteWALSegmentsLister = listValueLogSegments

func rewriteAllowDictForSmallPayload(value []byte) bool {
	if len(value) < page.PageSize {
		return valuelog.HasCompactLeafLogPayload(value)
	}
	if len(value) == page.PageSize {
		return true
	}
	return outerleaf.HasMagic(value)
}

// ValueLogRewriteStats summarizes rewrite compaction results.
type ValueLogRewriteStats struct {
	SegmentsBefore int
	SegmentsAfter  int
	BytesBefore    int64
	BytesAfter     int64
	RecordsCopied  int
	// Value* counters track key/value-pointer payload copied by the main rewrite
	// pointer swap path.
	ValueRecordsCopied int
	ValueBytesCopied   int64
	// DiscardedValueBytesCopied tracks copied bytes (preferring
	// SourceBytesProcessed, falling back to ValueBytesCopied) discarded when a
	// deferred rewrite aborts before publishing.
	DiscardedValueBytesCopied int64
	// SourceSegmentsRequested is the number of source segments selected for this
	// rewrite run after applying selection filters.
	SourceSegmentsRequested int
	// SourceChunksRequested is the number of explicit source chunks selected for
	// this rewrite run when chunk-restricted execution is used.
	SourceChunksRequested int
	// SegmentCountReductionAborted is true when a deferred segment-reduction
	// or multi-source coalescing rewrite aborted before publishing (for example,
	// output segments >= contributing sources or an early copy-budget stop).
	SegmentCountReductionAborted bool
	// SourceSegmentsStillReferenced is the subset of selected source segments
	// that remained referenced after rewrite pointer swaps and cleanup.
	SourceSegmentsStillReferenced  int
	RemoteImmutableSkippedSegments int
	RemoteImmutableSkippedBytes    int64
	// SourceSegmentsUnreferenced is the subset of selected source segments that
	// became unreferenced after rewrite pointer swaps and cleanup.
	SourceSegmentsUnreferenced int
	// SourceBytesRequested is the total bytes across selected source segments.
	SourceBytesRequested int64
	// SourceBytesStillReferenced is the bytes of selected source segments that
	// remained referenced after rewrite pointer swaps and cleanup.
	SourceBytesStillReferenced int64
	// SourceBytesUnreferenced is the bytes of selected source segments that
	// became unreferenced after rewrite pointer swaps and cleanup.
	SourceBytesUnreferenced int64
	// SourceBytesProcessed is the bounded subset of selected source bytes
	// actually rewritten in this pass. When zero, the rewrite either copied
	// nothing or ran without a per-pass source-byte bound.
	SourceBytesProcessed int64
	// SourceFileIDsStillReferenced records which selected source segments
	// remained referenced after cleanup.
	SourceFileIDsStillReferenced []uint32
	// SourceFileIDsUnreferenced records which selected source segments became
	// fully unreferenced after cleanup.
	SourceFileIDsUnreferenced []uint32
	// RetiredRemoteSegmentIDs records mounted remote value-log segment IDs
	// selected via ValueLogRewriteOnlineOptions.AllowRemoteRehydration that have
	// zero remaining live references after rewrite commits. Remote segments are
	// never unlinked locally; callers may unmount or garbage-collect them
	// externally. Sorted ascending.
	RetiredRemoteSegmentIDs []uint32
	// RetiredRemoteSegmentPaths records the canonical diagnostic paths matching
	// RetiredRemoteSegmentIDs in the same sorted-by-ID order.
	RetiredRemoteSegmentPaths []string
	// SourceSegmentsReclaimed is the number of unreferenced source segments
	// deleted by a caller-managed reclaim path after rewrite. Backend rewrite
	// itself leaves this zero when active/protected segment safety prevents
	// immediate deletion.
	SourceSegmentsReclaimed int
	// CompressionCounters records the 5 shared bounded decision keys
	// (requested_intent, effective_intent, winner_codec, skip_reason,
	// holdoff_active) from #658/#670 for this rewrite pass.
	CompressionCounters compresspolicy.BoundedDecisionCounters `json:"compression_counters,omitempty"`
	// SourceBytesReclaimed is the number of unreferenced source bytes deleted by
	// a caller-managed reclaim path after rewrite.
	SourceBytesReclaimed int64
	// SourceSegmentsRetainedRecoverableRootStale reports retirement candidates
	// retained because the recoverable-root basis changed during cleanup.
	SourceSegmentsRetainedRecoverableRootStale int
	SourceBytesRetainedRecoverableRootStale    int64
	// LeafGenerationCleanupRetainedRecoverableRootStale reports that the
	// post-rewrite leaf-generation cleanup retained its candidates because the
	// recoverable-root basis changed after pointer swaps committed.
	LeafGenerationCleanupRetainedRecoverableRootStale bool

	TemplateRecordsAttempted int
	TemplateRecordsKept      int
	TemplateInputBytes       int64
	TemplateOutputBytes      int64

	TemplatePointerRecordsAttempted int
	TemplatePointerRecordsKept      int
	TemplatePointerInputBytes       int64
	TemplatePointerOutputBytes      int64
	TemplatePointerReasons          map[string]uint64

	TemplateOuterLeafRecordsAttempted int
	TemplateOuterLeafRecordsKept      int
	TemplateOuterLeafInputBytes       int64
	TemplateOuterLeafOutputBytes      int64
	TemplateOuterLeafReasons          map[string]uint64
}

// ValueLogRewritePlan summarizes which segments a sparse online rewrite would
// target given the current value-log set and selection knobs.
//
// It is intended for cached-mode maintenance schedulers to decide whether a
// rewrite run is worth performing without forcing the rewrite implementation
// to do expensive live-byte estimation work twice.
type ValueLogRewritePlanSegment struct {
	FileID               uint32
	BytesTotal           int64
	BytesLive            int64
	BytesStale           int64
	StaleRatio           float64
	CodecUpgradeEligible bool
	// CoalesceOnly reports that this segment was selected solely to coalesce
	// small sealed rewrite-lane segments together. Callers slicing a plan into
	// smaller execution batches must keep at least two coalescing peers
	// together or defer them so a single segment is never rewritten alone.
	CoalesceOnly bool
	// CoalescePeer reports that this segment is a member of the selected
	// coalescing group (including an already-selected small rewrite-lane stale
	// segment paired with a CoalesceOnly peer). Unrelated stale segments leave
	// this false so they cannot satisfy a CoalesceOnly peer requirement.
	CoalescePeer bool
}

type ValueLogRewritePlan struct {
	// SourceFileIDs are the selected value-log segment IDs. The slice is sorted.
	SourceFileIDs []uint32
	// SelectedSegments summarizes per-segment live/stale estimates for the
	// selected SourceFileIDs when live-byte estimation was performed.
	//
	// When present, it is ordered by FileID ascending.
	SelectedSegments []ValueLogRewritePlanSegment

	SegmentsTotal    int
	SegmentsSelected int

	BytesTotal int64
	BytesLive  int64
	BytesStale int64

	SelectedBytesTotal int64
	SelectedBytesLive  int64
	SelectedBytesStale int64

	// AgeBlocked* summarizes candidate segments excluded by MinSegmentAge while
	// evaluating sparse rewrite candidates. These counters are age-filter
	// diagnostics, not a guarantee that every counted segment would otherwise
	// satisfy stale/live rewrite thresholds.
	AgeBlockedSegments                int
	AgeBlockedBytesTotal              int64
	AgeBlockedBytesLive               int64
	AgeBlockedBytesStale              int64
	AgeBlockedMinRemainingAge         time.Duration
	RemoteImmutableSkippedSegments    int
	RemoteImmutableSkippedBytes       int64
	CodecUpgradeSegments              int
	CodecUpgradeBytes                 int64
	CodecUpgradeSkippedPareto         int
	CodecUpgradeSkippedIncompressible int
	skippedCoalesceForUnrelatedStale  bool
}

// ValueLogRewriteOnlineOptions controls online rewrite behavior.
type ValueLogRewriteOnlineOptions struct {
	// BatchSize bounds pointer swaps per commit.
	BatchSize int
	// SyncEachBatch forces fsync durability boundaries for each rewritten batch.
	SyncEachBatch bool
	// RotateActiveSegments seals and rotates active value-log writer segments
	// onto fresh sequence numbers before running online rewrite. This ensures
	// pre-existing active segments (for example, segments written under a
	// retired encryption key before live KeyRing rotation) become sealed,
	// non-active, and eligible for physical deletion once their live pointers
	// are rewritten.
	RotateActiveSegments bool
	// MaxSegmentBytes bounds new value-log segment size during rewrite.
	// <=0 uses a default.
	MaxSegmentBytes int64
	// LocalityPolicy controls ordering of rewritten pointer candidates within
	// each batch.
	LocalityPolicy ValueLogRewriteLocalityPolicy
	// SourceFileIDs restricts rewrite to pointers currently referencing these
	// value-log segment IDs. Missing IDs are ignored.
	SourceFileIDs []uint32
	// SourceChunks restrict rewrite to explicit value-log chunks. When non-empty,
	// they take precedence over SourceFileIDs and sparse segment selection.
	SourceChunks []ValueLogRewritePlanChunk
	// SourceChunkBytes is the chunk width used to interpret SourceChunks.
	SourceChunkBytes int64
	// ProtectedPaths are value-log segment paths that must not be marked zombie
	// during rewrite cleanup.
	//
	// Cleanup also avoids zombifying currently-active pre-existing segments
	// because concurrent writers may still be appending records whose pointers
	// are not yet visible in the backend index.
	ProtectedPaths []string
	// LeafGenerationProtectedRootIDs are additional roots to preserve if rewrite
	// cleanup runs leaf-generation GC after publishing rewritten value pointers.
	LeafGenerationProtectedRootIDs []uint64
	// LeafGenerationProtectedSystemRootIDs are system roots whose collection
	// descriptors should be expanded if rewrite cleanup runs leaf-generation GC.
	LeafGenerationProtectedSystemRootIDs []uint64
	// MaxSourceSegments bounds the number of source segments selected by sparse
	// segment selection. Applies only when SourceFileIDs is empty.
	MaxSourceSegments int
	// MaxSourceBytes bounds estimated live bytes selected by sparse segment
	// selection. Applies only when SourceFileIDs is empty.
	MaxSourceBytes int64
	// MaxCopiedBytes bounds the selected source bytes actually rewritten in this
	// pass. <=0 disables the bound.
	MaxCopiedBytes int64
	// MinSegmentStaleRatio requires stale_bytes/segment_size to be at least this
	// value (0..1) when sparse segment selection is used.
	MinSegmentStaleRatio float64
	// MinSegmentStaleBytes requires estimated stale bytes to be at least this
	// threshold when sparse segment selection is used.
	MinSegmentStaleBytes int64
	// MinSegmentStaleBytesCapRatio caps MinSegmentStaleBytes to this fraction of
	// each candidate segment's size. It lets callers retain an absolute floor
	// for large segments without permanently excluding a small segment that
	// already meets its stale-ratio policy. <=0 disables the cap.
	MinSegmentStaleBytesCapRatio float64
	// MinSegmentAge excludes very recent source segments from sparse selection.
	// This is useful for cached maintenance so freshly-written segments are not
	// immediately churned by rewrite during sustained ingest.
	MinSegmentAge time.Duration
	// ReserveRIDs allocates a contiguous RID range for rewrite-created records.
	// Cached-mode callers should provide the live runtime allocator here so
	// online rewrite and foreground writes share one RID namespace.
	ReserveRIDs func(count int) (start uint64, err error)
	// AllowRemoteRehydration permits online rewrite on hybrid read-write DBs
	// (Options.ValueLog.AllowHybridRemoteReadWrite == true) to select mounted
	// remote value-log segments, copy their live records into fresh local
	// segments, and report newly unreferenced remote segments in
	// ValueLogRewriteStats.RetiredRemoteSegmentIDs and
	// RetiredRemoteSegmentPaths without ever removing remote files.
	// Default false preserves the immutable remote-segment skip guarantee.
	AllowRemoteRehydration bool
	// CodecUpgradeToZSTD admits sealed, non-active, local value-log segments
	// containing live MinLZ-compressed frames for sparse rewrite when the DB's
	// rewrite target block codec is ZSTD, even if stale-byte thresholds are not
	// met. Real stale candidates always rank ahead of 0%-stale codec-upgrade
	// candidates.
	CodecUpgradeToZSTD bool
	// consolidateSmallPrimarySegmentsMaxBytes enables consolidation of sealed,
	// non-active, non-protected local lane-0 value-log segments with
	// 0 < size <= this threshold (mirroring CompactStorageFull's small
	// leaf-generation consolidation). Zero disables consolidation.
	consolidateSmallPrimarySegmentsMaxBytes        int64
	consolidateSmallPrimarySegmentsMinCount        int
	consolidateSmallPrimarySegmentsStandaloneCount int
	// compressionTier selects the compresspolicy lifecycle tier for online
	// rewrite. Zero defaults to TierGen1WarmRewrite; CompactStorage sets
	// TierColdCompact so cold compaction resolves cold ZSTD levels.
	compressionTier compresspolicy.LifecycleTier
	// promotionIntent optionally carries the compiled compresspolicy.Intent
	// into segment selection helpers without changing shared helper signatures.
	promotionIntent *compresspolicy.Intent
	// precomputedAudit optionally carries verified CompactStorage audit output
	// (source segment selection, live bytes, and reachability maps) so online
	// rewrite can skip redundant reachability scans when StateToken, value-log
	// set contents/sizes, and protected paths still match exactly.
	precomputedAudit *precomputedValueLogRewriteAudit
	// reservedRewriteLanes carries valuelog.Manager.ReservedRewriteLanes into
	// sparse selection so producer lanes are never coalesced as rewrite lanes.
	reservedRewriteLanes []uint32
	// coalesceTargetSegmentBytes carries the effective target segment size
	// (including cold-tier caps) into small rewrite-lane coalescing.
	coalesceTargetSegmentBytes int64
	// AllowSmallRewriteLaneCoalesce opts sparse selection into coalescing
	// multiple small sealed rewrite-lane (253) segments even when their stale
	// ratio/bytes fall below MinSegmentStaleRatio/MinSegmentStaleBytes. When
	// false, coalescing is disabled whenever MinSegmentStaleRatio > 0 or
	// MinSegmentStaleBytes > 0 so direct callers' explicit stale thresholds
	// remain exact conjunctive admission gates.
	AllowSmallRewriteLaneCoalesce bool
	// AllowSmallPrimarySegmentConsolidation opts online selection/follow-up
	// coalescing into consolidating small sealed primary (lane 0) segments
	// (baseline 4 MiB on small DBs, scaling adaptively up to 32 MiB when
	// total segment count exceeds valuelog.MaxMappedSealedSegments, capped at
	// target/2) when rewrite lanes have no coalesce peers.
	AllowSmallPrimarySegmentConsolidation bool
	// RequireSegmentCountReduction aborts without publishing when a rewrite
	// pass emits at least as many output segments as input segments (used for
	// CoalesceOnly passes so compressed segments whose decoded payloads exceed
	// target/2 cannot churn endlessly).
	RequireSegmentCountReduction bool
	// RequireMultipleContributingSources aborts without publishing if fewer
	// than two source segments contribute live swaps (used for mixed stale +
	// CoalesceOnly ledgers so losing the stale peer never rewrites the lone
	// CoalesceOnly peer by itself).
	RequireMultipleContributingSources bool
	// RequiredContributingPeerIDs, when non-empty and
	// RequireMultipleContributingSources is true, requires at least two
	// distinct surviving/contributing source segments from this peer set
	// before publishing (preventing an unrelated stale segment from
	// satisfying a CoalesceOnly segment's peer requirement).
	RequiredContributingPeerIDs []uint32
	// CoalesceOnlySourceFileIDs optionally identifies which source segments
	// in a mixed plan were admitted solely to coalesce. If every contributing
	// source segment at publish time belongs to this set (i.e. no ordinary
	// stale source contributed live swaps), segment-count reduction is enforced
	// before publishing so vanished stale references cannot publish
	// non-reducing compressed churn.
	CoalesceOnlySourceFileIDs []uint32
	// coalesceSkipGroups carries exact (target, sorted fileID:size:live) keys
	// of standalone CoalesceOnly groups previously observed to produce no
	// segment-count reduction.
	coalesceSkipGroups map[string]struct{}
	// coalesceSaturated indicates the bounded skip-group cache saturated and
	// standalone coalescing is cooling down to avoid evict/retry cycling.
	coalesceSaturated bool
	// coalesceWritableFileIDs, when non-nil, carries the verified set of
	// currently writable value-log file IDs from valuelog.Manager so sealed
	// singleton spilled rewrite lanes (highest-seq file in a lane with no open
	// writer) can still enter the coalescing pool.
	coalesceWritableFileIDs map[uint32]struct{}
	// coalesceOnlyPass runs a decoupled follow-up pass that considers only
	// small sealed lane-253 coalescing candidates (skipping unrelated stale or
	// codec-upgrade sources) so producer rewrites cannot starve coalescing
	// without mixing CoalesceOnly additions into unrelated stale batches.
	coalesceOnlyPass bool
	// disableSmallRewriteLaneCoalesce unconditionally disables small
	// rewrite-lane coalescing (used for stale-only retries when callers passed
	// zero stale thresholds, where AllowSmallRewriteLaneCoalesce=false alone
	// still auto-enables coalescing).
	disableSmallRewriteLaneCoalesce bool
	// runFollowUpCoalesce is set to true by valueLogRewriteOnlineOnceWithOwner
	// when unrelated stale work caused CoalesceOnly additions to be skipped.
	runFollowUpCoalesce *bool
	// firstPassSelectedLiveBytes records the estimated live bytes selected by
	// the first pass so the follow-up coalescing pass charges MaxSourceBytes
	// against estimated live bytes rather than physical segment sizes.
	firstPassSelectedLiveBytes *int64
	// capturedSourceSizes, when non-nil, receives the map of selected source
	// file IDs to physical file sizes so follow-up stat merging deduplicates
	// overlapping source IDs and byte totals accurately.
	capturedSourceSizes *map[uint32]int64
	// retryStaleOnlyWithoutCoalesce is set to true when an automatically
	// constructed mixed plan exceeds the deferred swap cap (with clean
	// unpublished-output teardown and no caller-supplied guards), signaling
	// the wrapper to retry ordinary stale reclamation without coalescing.
	retryStaleOnlyWithoutCoalesce *bool
	// strictFirstRecordCopyBudget enforces MaxCopiedBytes even on the first
	// scanned record (used on stale-only retries after discarded copy work so
	// discarded + processed never exceeds the caller's original MaxCopiedBytes).
	strictFirstRecordCopyBudget bool
	// coalesceCopyBytesByID carries per-segment live record lengths excluding
	// 4 CRC bytes per physical record so MaxCopiedBytes selection matches
	// execution byte accounting.
	coalesceCopyBytesByID map[uint32]int64
}

const (
	maxRewriteCoalesceSkipGroups = 64
	rewriteCoalesceSkipTTL       = 10 * time.Minute
)

func rewriteCoalesceGroupKey(targetSegBytes int64, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) string {
	if len(ids) < rewriteCoalesceMinCount {
		return ""
	}
	sorted := make([]uint32, 0, len(ids))
	for id := range ids {
		if id == 0 {
			continue
		}
		sorted = append(sorted, id)
	}
	if len(sorted) < rewriteCoalesceMinCount {
		return ""
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var b strings.Builder
	fmt.Fprintf(&b, "t=%d", targetSegBytes)
	for _, id := range sorted {
		live := int64(0)
		if liveByID != nil {
			live = liveByID[id]
		}
		if live < 0 {
			live = 0
		}
		if sz := sizes[id]; sz > 0 && live > sz {
			live = sz
		}
		fmt.Fprintf(&b, ",%d:%d:%d", id, sizes[id], live)
	}
	return b.String()
}

func (db *DB) snapshotRewriteCoalesceSkipGroups() map[string]struct{} {
	groups, _ := db.snapshotRewriteCoalesceSkipState()
	return groups
}

func (db *DB) snapshotRewriteCoalesceSkipState() (map[string]struct{}, bool) {
	if db == nil {
		return nil, false
	}
	now := time.Now()
	db.rewriteCoalesceSkipMu.Lock()
	defer db.rewriteCoalesceSkipMu.Unlock()
	saturated := db.rewriteCoalesceSaturatedUntil.After(now)
	if len(db.rewriteCoalesceSkipGroups) == 0 {
		return nil, saturated
	}
	out := make(map[string]struct{}, len(db.rewriteCoalesceSkipGroups))
	for k, expiresAt := range db.rewriteCoalesceSkipGroups {
		if !expiresAt.After(now) {
			delete(db.rewriteCoalesceSkipGroups, k)
			continue
		}
		out[k] = struct{}{}
	}
	if len(out) == 0 {
		return nil, saturated
	}
	return out, saturated
}

func rewriteCoalesceSwapCapGroupKey(targetSegBytes int64, batchSize int, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) string {
	base := rewriteCoalesceGroupKey(targetSegBytes, ids, sizes, liveByID)
	if base == "" {
		return ""
	}
	return fmt.Sprintf("b=%d,%s", batchSize, base)
}

func parseRewriteCoalesceBudgetCapKey(key string) (maxCopiedBytes int64, base string, ok bool) {
	if !strings.HasPrefix(key, "c=") {
		return 0, "", false
	}
	comma := strings.IndexByte(key, ',')
	if comma <= 2 || comma+1 >= len(key) {
		return 0, "", false
	}
	v, err := strconv.ParseInt(key[2:comma], 10, 64)
	if err != nil || v <= 0 {
		return 0, "", false
	}
	return v, key[comma+1:], true
}

func rewriteCoalesceGroupSkipped(skipGroups map[string]struct{}, targetSegBytes int64, batchSize int, maxCopiedBytes int64, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) bool {
	if len(skipGroups) == 0 {
		return false
	}
	base := rewriteCoalesceGroupKey(targetSegBytes, ids, sizes, liveByID)
	if base == "" {
		return false
	}
	if _, skip := skipGroups[base]; skip {
		return true
	}
	if batchSize > 0 {
		if _, skip := skipGroups[fmt.Sprintf("b=%d,%s", batchSize, base)]; skip {
			return true
		}
	}
	if maxCopiedBytes > 0 {
		if _, skip := skipGroups[fmt.Sprintf("c=%d,%s", maxCopiedBytes, base)]; skip {
			return true
		}
		// Monotonic budget check: if this exact group already overflowed an
		// equal or larger copy budget (cachedMax >= maxCopiedBytes), it will
		// also overflow this smaller budget. Map size is bounded by
		// maxRewriteCoalesceSkipGroups (64).
		for k := range skipGroups {
			if cachedMax, cachedBase, ok := parseRewriteCoalesceBudgetCapKey(k); ok && cachedBase == base && cachedMax >= maxCopiedBytes {
				return true
			}
		}
	}
	return false
}

func (db *DB) recordNonReducibleCoalesceGroup(targetSegBytes int64, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) {
	if db == nil {
		return
	}
	db.recordCoalesceSkipKey(rewriteCoalesceGroupKey(targetSegBytes, ids, sizes, liveByID))
}

func (db *DB) recordSwapCapCoalesceGroup(targetSegBytes int64, batchSize int, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) {
	if db == nil {
		return
	}
	db.recordCoalesceSkipKey(rewriteCoalesceSwapCapGroupKey(targetSegBytes, batchSize, ids, sizes, liveByID))
}

func (db *DB) recordBudgetCapCoalesceGroup(targetSegBytes int64, maxCopiedBytes int64, ids map[uint32]struct{}, sizes map[uint32]int64, liveByID map[uint32]int64) {
	if db == nil || maxCopiedBytes <= 0 {
		return
	}
	base := rewriteCoalesceGroupKey(targetSegBytes, ids, sizes, liveByID)
	if base == "" {
		return
	}
	db.recordBudgetCapCoalesceSkipKey(base, maxCopiedBytes)
}

func (db *DB) recordBudgetCapCoalesceSkipKey(base string, maxCopiedBytes int64) {
	if db == nil || base == "" || maxCopiedBytes <= 0 {
		return
	}
	now := time.Now()
	db.rewriteCoalesceSkipMu.Lock()
	defer db.rewriteCoalesceSkipMu.Unlock()
	if db.rewriteCoalesceSkipGroups == nil {
		db.rewriteCoalesceSkipGroups = make(map[string]time.Time)
	} else {
		for k, expiresAt := range db.rewriteCoalesceSkipGroups {
			if !expiresAt.After(now) {
				delete(db.rewriteCoalesceSkipGroups, k)
				continue
			}
			if cachedMax, cachedBase, ok := parseRewriteCoalesceBudgetCapKey(k); ok && cachedBase == base {
				if cachedMax >= maxCopiedBytes {
					// Existing entry already covers this budget (equal or larger);
					// refresh its TTL without duplicating keys or triggering eviction.
					db.rewriteCoalesceSkipGroups[k] = now.Add(rewriteCoalesceSkipTTL)
					return
				}
				// Supersede smaller budget entry for the same base group so
				// varying followUp.MaxCopiedBytes values cannot churn the 64-entry map.
				delete(db.rewriteCoalesceSkipGroups, k)
			}
		}
		if len(db.rewriteCoalesceSkipGroups) >= maxRewriteCoalesceSkipGroups {
			var oldestKey string
			var oldestExp time.Time
			first := true
			for k, exp := range db.rewriteCoalesceSkipGroups {
				if first || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
					first = false
				}
			}
			if oldestKey != "" {
				delete(db.rewriteCoalesceSkipGroups, oldestKey)
			}
			db.rewriteCoalesceSaturatedUntil = now.Add(rewriteCoalesceSkipTTL)
		}
	}
	db.rewriteCoalesceSkipGroups[fmt.Sprintf("c=%d,%s", maxCopiedBytes, base)] = now.Add(rewriteCoalesceSkipTTL)
}

const maxSizeRotatedCoalescePairsPerCall = 16

func (db *DB) recordSizeRotatedCoalescePairs(opts ValueLogRewriteOnlineOptions, created []rewriteCreatedSegment) {
	if db == nil || len(created) < 2 {
		return
	}
	maxBytes := db.effectiveValueLogRewriteMaxSegmentBytes(opts)
	smallMax := rewriteCoalesceMaxSegmentBytesForTarget(maxBytes)
	batchSize := normalizeValueLogRewriteBatchSize(opts.BatchSize)
	if smallMax <= 0 || batchSize <= 0 {
		return
	}
	type smallCreatedSeg struct {
		fileID            uint32
		size              int64
		minRecordEstimate int64
		rotatedForMaxSize bool
		ok                bool
	}
	// Preserve original created-slice indices so an ineligible middle segment
	// never makes two non-adjacent segments look adjacent.
	slots := make([]smallCreatedSeg, len(created))
	for i, seg := range created {
		if seg.fileID == 0 || seg.path == "" {
			continue
		}
		lane, _ := valuelog.DecodeFileID(seg.fileID)
		if lane != defaultRewriteLaneID {
			continue
		}
		info, err := os.Stat(seg.path)
		if err != nil {
			continue
		}
		size := info.Size()
		if size <= 0 || size > smallMax {
			continue
		}
		slots[i] = smallCreatedSeg{
			fileID:            seg.fileID,
			size:              size,
			minRecordEstimate: seg.minRecordEstimate,
			rotatedForMaxSize: seg.rotatedForMaxSize,
			ok:                true,
		}
	}
	recordPair := func(a, b smallCreatedSeg) {
		ids := map[uint32]struct{}{a.fileID: {}, b.fileID: {}}
		sizes := map[uint32]int64{a.fileID: a.size, b.fileID: b.size}
		live := map[uint32]int64{a.fileID: a.size, b.fileID: b.size}
		db.recordCoalesceSkipKey(rewriteCoalesceSwapCapGroupKey(maxBytes, batchSize, ids, sizes, live))
	}
	recorded := 0
	for i := 0; i < len(slots)-1 && recorded < maxSizeRotatedCoalescePairsPerCall; i++ {
		if !slots[i].rotatedForMaxSize || !slots[i].ok || !slots[i+1].ok {
			continue
		}
		recordPair(slots[i], slots[i+1])
		recorded++
	}
	// Phase 2 of selectRewriteSourceSegments can drop a middle segment and
	// propose a non-adjacent pair from the same size-rotated run. Only record
	// non-adjacent pairs that are strictly proven unable to accept even one
	// record from the other segment in either order under maxBytes.
	for i := 0; i < len(slots)-2 && recorded < maxSizeRotatedCoalescePairsPerCall; i++ {
		a := slots[i]
		if !a.rotatedForMaxSize || !a.ok || a.minRecordEstimate <= 0 {
			continue
		}
		for j := i + 2; j < len(slots) && recorded < maxSizeRotatedCoalescePairsPerCall; j++ {
			b := slots[j]
			if !b.ok || b.minRecordEstimate <= 0 {
				continue
			}
			if a.size+b.minRecordEstimate <= maxBytes || b.size+a.minRecordEstimate <= maxBytes {
				continue
			}
			recordPair(a, b)
			recorded++
		}
	}
}

func (db *DB) recordCoalesceSkipKey(key string) {
	if db == nil || key == "" {
		return
	}
	now := time.Now()
	db.rewriteCoalesceSkipMu.Lock()
	defer db.rewriteCoalesceSkipMu.Unlock()
	if db.rewriteCoalesceSkipGroups == nil {
		db.rewriteCoalesceSkipGroups = make(map[string]time.Time)
	} else {
		for k, expiresAt := range db.rewriteCoalesceSkipGroups {
			if !expiresAt.After(now) {
				delete(db.rewriteCoalesceSkipGroups, k)
			}
		}
		if len(db.rewriteCoalesceSkipGroups) >= maxRewriteCoalesceSkipGroups {
			var oldestKey string
			var oldestExp time.Time
			first := true
			for k, exp := range db.rewriteCoalesceSkipGroups {
				if first || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
					first = false
				}
			}
			if oldestKey != "" {
				delete(db.rewriteCoalesceSkipGroups, oldestKey)
			}
			// Mark standalone coalescing saturated until cooldown expires so
			// evicting the oldest pair does not restart cycling from pair 1.
			db.rewriteCoalesceSaturatedUntil = now.Add(rewriteCoalesceSkipTTL)
		}
	}
	db.rewriteCoalesceSkipGroups[key] = now.Add(rewriteCoalesceSkipTTL)
}

type precomputedValueLogRewriteAudit struct {
	stateToken                       StateToken
	valueLogFiles                    map[uint32]*valuelog.File
	valueLogFileSizes                map[uint32]int64
	protectedPathSetHash             [32]byte
	activeIDs                        map[uint32]struct{}
	sourceFileIDs                    []uint32
	coalesceOnly                     bool
	coalescePeerIDs                  []uint32
	coalesceOnlyIDs                  []uint32
	skippedCoalesceForUnrelatedStale bool
	selectedLiveBytes                int64
	liveBytesBySegment               map[uint32]int64
	referencedSegments               map[uint32]struct{}
	referencedSegmentsByRoot         map[uint64]map[uint32]struct{}
	rootUsesAllOuterLeafRefs         map[uint64]bool
}

func (db *DB) capturePrecomputedValueLogRewriteAudit(auditSession *compactStorageAuditSession, plan ValueLogRewritePlan, expectedToken StateToken) *precomputedValueLogRewriteAudit {
	if db == nil || auditSession == nil || !auditSession.valid || !auditSession.selectionActiveIDsValid {
		return nil
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	view := db.snapshotViewRO.Load()
	var state *DBState
	if view != nil {
		state = view.state
	}
	if state == nil || !compactStorageAuditStateMatches(state, auditSession.key) {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return nil
	}
	token, ok := stateTokenFromState(state)
	if !ok || token != expectedToken {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return nil
	}
	db.acquireStateValueLogSetLocked(state)
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { _ = db.releaseStateValueLogSet(state) }()

	if !db.compactStorageAuditCurrentMatches(state, auditSession.key) {
		return nil
	}

	var (
		files     map[uint32]*valuelog.File
		sizes     map[uint32]int64
		activeIDs map[uint32]struct{}
	)
	if state.ValueLogSet != nil && len(state.ValueLogSet.Files) > 0 {
		files = make(map[uint32]*valuelog.File, len(state.ValueLogSet.Files))
		sizes = make(map[uint32]int64, len(auditSession.selectionFileSizes))
		for id, f := range state.ValueLogSet.Files {
			files[id] = f
			// Only record sizes for files that participated in ordinary
			// value-log selection; leaf-log and remote segments are still
			// checked by exact file identity in valueLogFileMapsMatch.
			if sz, ok := auditSession.selectionFileSizes[id]; ok {
				sizes[id] = sz
			}
		}
	}
	if len(auditSession.selectionActiveIDs) > 0 {
		activeIDs = make(map[uint32]struct{}, len(auditSession.selectionActiveIDs))
		for id := range auditSession.selectionActiveIDs {
			activeIDs[id] = struct{}{}
		}
	}
	coalesceOnly := false
	hasCoalesceOnly := false
	var coalescePeerIDs []uint32
	var coalesceOnlyIDs []uint32
	if len(plan.SelectedSegments) >= 2 && len(plan.SelectedSegments) == len(plan.SourceFileIDs) {
		coalesceOnly = true
		for _, seg := range plan.SelectedSegments {
			if seg.CoalesceOnly {
				hasCoalesceOnly = true
				if seg.FileID != 0 {
					coalesceOnlyIDs = append(coalesceOnlyIDs, seg.FileID)
				}
			} else {
				coalesceOnly = false
			}
			if seg.CoalescePeer && seg.FileID != 0 {
				coalescePeerIDs = append(coalescePeerIDs, seg.FileID)
			}
		}
	}
	if coalesceOnly || !hasCoalesceOnly {
		coalescePeerIDs = nil
		coalesceOnlyIDs = nil
	}
	return &precomputedValueLogRewriteAudit{
		stateToken:                       token,
		valueLogFiles:                    files,
		valueLogFileSizes:                sizes,
		protectedPathSetHash:             auditSession.key.ProtectedPathSetHash,
		activeIDs:                        activeIDs,
		sourceFileIDs:                    append([]uint32(nil), plan.SourceFileIDs...),
		coalesceOnly:                     coalesceOnly,
		coalescePeerIDs:                  coalescePeerIDs,
		coalesceOnlyIDs:                  coalesceOnlyIDs,
		skippedCoalesceForUnrelatedStale: plan.skippedCoalesceForUnrelatedStale,
		selectedLiveBytes:                plan.SelectedBytesLive,
		liveBytesBySegment:               auditSession.raw.valueLogLiveBytesBySegment,
		referencedSegments:               auditSession.raw.valueLogReferencedSegments,
		referencedSegmentsByRoot:         auditSession.raw.valueLogReferencedSegmentsByRoot,
		rootUsesAllOuterLeafRefs:         auditSession.raw.rootUsesAllOuterLeafRefs,
	}
}

func valueLogFileMapsMatch(a map[uint32]*valuelog.File, expectedFiles map[uint32]*valuelog.File) bool {
	if len(a) != len(expectedFiles) {
		return false
	}
	for id, f := range expectedFiles {
		cur, ok := a[id]
		if !ok || cur != f {
			return false
		}
	}
	return true
}

func valueLogFileMapsMatchWithSizes(a map[uint32]*valuelog.File, expectedFiles map[uint32]*valuelog.File, expectedSizes map[uint32]int64, knownSizes map[uint32]int64) bool {
	if len(a) != len(expectedFiles) {
		return false
	}
	for id, f := range expectedFiles {
		cur, ok := a[id]
		if !ok || cur != f {
			return false
		}
		if expectedSizes == nil {
			continue
		}
		expectedSize, hasExpected := expectedSizes[id]
		if !hasExpected {
			continue
		}
		var size int64
		if known, hasKnown := knownSizes[id]; hasKnown {
			size = known
		} else {
			size = fileSize(cur)
		}
		if size != expectedSize {
			return false
		}
	}
	return true
}

func (db *DB) precomputedValueLogRewriteAuditStateMatches(p *precomputedValueLogRewriteAudit) bool {
	if db == nil || p == nil {
		return false
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	view := db.snapshotViewRO.Load()
	var state *DBState
	if view != nil {
		state = view.state
	}
	if state == nil {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return false
	}
	token, ok := stateTokenFromState(state)
	if !ok || token != p.stateToken {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return false
	}
	db.acquireStateValueLogSetLocked(state)
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { _ = db.releaseStateValueLogSet(state) }()

	var curFiles map[uint32]*valuelog.File
	if state.ValueLogSet != nil {
		curFiles = state.ValueLogSet.Files
	}
	return valueLogFileMapsMatch(curFiles, p.valueLogFiles)
}

func (db *DB) precomputedValueLogRewriteAuditMatches(p *precomputedValueLogRewriteAudit, currentSet *valuelog.Set, protectedPaths []string, knownSizes map[uint32]int64) bool {
	if db == nil || p == nil {
		return false
	}
	if hashCompactStorageProtectedPaths(canonicalCompactStorageProtectedPaths(protectedPaths)) != p.protectedPathSetHash {
		return false
	}
	var setFiles map[uint32]*valuelog.File
	if currentSet != nil {
		setFiles = currentSet.Files
	}
	if !valueLogFileMapsMatchWithSizes(setFiles, p.valueLogFiles, p.valueLogFileSizes, knownSizes) {
		return false
	}
	return db.precomputedValueLogRewriteAuditStateMatches(p)
}

func valueLogIDSetsEqual(a, b map[uint32]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for id := range a {
		if _, ok := b[id]; !ok {
			return false
		}
	}
	return true
}

func (db *DB) precomputedValueLogRewriteAuditTokenMatches(p *precomputedValueLogRewriteAudit) bool {
	if db == nil || p == nil {
		return false
	}
	curToken, ok := db.StateToken()
	return ok && curToken == p.stateToken
}

func effectiveRewriteTier(tier compresspolicy.LifecycleTier) compresspolicy.LifecycleTier {
	if tier == 0 {
		return compresspolicy.TierGen1WarmRewrite
	}
	return tier
}

type rewriteSwap struct {
	key    []byte
	oldPtr page.ValuePtr
	newPtr page.ValuePtr
}

type rewriteCandidate struct {
	key         []byte
	oldPtr      page.ValuePtr
	sourceBytes int64
}

type collectionRewriteRootState struct {
	descriptorKey          []byte
	descriptorAliases      [][]byte
	rootID                 uint64
	inspectedRootID        uint64
	systemRoot             uint64
	systemEpoch            uint64
	systemEpochSet         bool
	storagePolicy          OrderedRootStoragePolicy
	zeroOuterLeafRefs      bool
	zeroOuterLeafRefsKnown bool
}

type rewriteSourceSelectionStats struct {
	ageBlockedSegments                int
	ageBlockedBytesTotal              int64
	ageBlockedBytesLive               int64
	ageBlockedBytesStale              int64
	ageBlockedMinRemainingAge         time.Duration
	codecUpgradeIDs                   map[uint32]struct{}
	coalesceOnlyIDs                   map[uint32]struct{}
	coalescePeerIDs                   map[uint32]struct{}
	codecUpgradeSkippedPareto         int
	codecUpgradeSkippedIncompressible int
	skippedCoalesceForUnrelatedStale  bool
}

type rewriteRIDAllocator struct {
	mu      sync.Mutex
	next    uint64
	reserve func(count int) (uint64, error)
}

func newRewriteRIDAllocator(start uint64, reserve func(count int) (uint64, error)) *rewriteRIDAllocator {
	return &rewriteRIDAllocator{
		next:    start,
		reserve: reserve,
	}
}

func validateRewriteRIDCount(count int) error {
	if count <= 0 {
		return fmt.Errorf("value-log rid allocator requires positive count: count=%d", count)
	}
	return nil
}

func validateRewriteRIDRange(start uint64, count int) error {
	if err := validateRewriteRIDCount(count); err != nil {
		return err
	}
	if start == 0 {
		return fmt.Errorf("value-log rid allocator returned rid 0: start=%d count=%d", start, count)
	}
	if uint64(count-1) > ^uint64(0)-start {
		return fmt.Errorf("value-log rid space exhausted: start=%d count=%d", start, count)
	}
	if uint64(count) > ^uint64(0)-start {
		return fmt.Errorf("value-log rid allocator exhausted next rid space: start=%d count=%d", start, count)
	}
	return nil
}

func (a *rewriteRIDAllocator) Reserve(count int) (uint64, error) {
	if a == nil {
		return 0, fmt.Errorf("value-log rid allocator unavailable")
	}
	if err := validateRewriteRIDCount(count); err != nil {
		return 0, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.reserve != nil {
		start, err := a.reserve(count)
		if err != nil {
			return 0, err
		}
		if err := validateRewriteRIDRange(start, count); err != nil {
			return 0, err
		}
		end := start + uint64(count) - 1
		if a.next != 0 && start < a.next {
			return 0, fmt.Errorf("value-log rid allocator returned overlapping range [%d,%d], need >= %d", start, end, a.next)
		}
		a.next = end + 1
		return start, nil
	}
	start := a.next
	if start == 0 {
		start = 1
	}
	if err := validateRewriteRIDRange(start, count); err != nil {
		return 0, err
	}
	a.next = start + uint64(count)
	return start, nil
}

func (a *rewriteRIDAllocator) Next() (uint64, error) {
	return a.Reserve(1)
}

func groupedRecordKeyForPtr(ptr page.ValuePtr) (groupedRecordKey, error) {
	if ptr.Offset < 4 {
		return groupedRecordKey{}, fmt.Errorf("vlog-rewrite: invalid pointer offset %d", ptr.Offset)
	}
	return groupedRecordKey{fileID: ptr.FileID, start: uint64(ptr.Offset - 4)}, nil
}

func formatValueLogPtr(ptr page.ValuePtr) string {
	return fmt.Sprintf("file=%d offset=%d grouped=%t", ptr.FileID, ptr.Offset, page.ValuePtrIsGrouped(ptr))
}

// ValueLogRewriteLocalityPolicy controls pointer rewrite ordering.
type ValueLogRewriteLocalityPolicy string

const (
	// ValueLogRewriteLocalityDefault preserves scan/input order.
	ValueLogRewriteLocalityDefault ValueLogRewriteLocalityPolicy = "default"
	// ValueLogRewriteLocalityGrouped orders by old segment+offset locality.
	ValueLogRewriteLocalityGrouped ValueLogRewriteLocalityPolicy = "grouped"
)

const defaultValueLogRewriteBatchSize = 256

func normalizeValueLogRewriteBatchSize(n int) int {
	if n <= 0 {
		return defaultValueLogRewriteBatchSize
	}
	return n
}

func normalizeValueLogRewriteLocalityPolicy(policy ValueLogRewriteLocalityPolicy) ValueLogRewriteLocalityPolicy {
	switch policy {
	case ValueLogRewriteLocalityGrouped:
		return ValueLogRewriteLocalityGrouped
	default:
		return ValueLogRewriteLocalityDefault
	}
}

func orderRewriteCandidates(candidates []rewriteCandidate, policy ValueLogRewriteLocalityPolicy) {
	if len(candidates) <= 1 {
		return
	}
	if policy != ValueLogRewriteLocalityGrouped {
		return
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		a := candidates[i]
		b := candidates[j]
		if a.oldPtr.FileID != b.oldPtr.FileID {
			return a.oldPtr.FileID < b.oldPtr.FileID
		}
		if a.oldPtr.Offset != b.oldPtr.Offset {
			return a.oldPtr.Offset < b.oldPtr.Offset
		}
		if a.oldPtr.Length != b.oldPtr.Length {
			return a.oldPtr.Length < b.oldPtr.Length
		}
		return bytes.Compare(a.key, b.key) < 0
	})
}

// valuelogBlockCodecFromDB maps Go option codecs onto concrete on-disk
// internal/valuelog wire IDs. ValueLogBlockAuto (0) never leaks onto the wire;
// ResolveValueLogBlockCodec resolves it to ValueLogBlockSnappy (wire tag 1)
// unless a caller explicitly pinned a concrete codec.
func valuelogBlockCodecFromDB(codec ValueLogBlockCodec) valuelog.BlockCodec {
	resolved, err := ResolveValueLogBlockCodec(codec, ValueLogBlockSnappy)
	if err != nil {
		return valuelog.BlockCodecSnappy
	}
	switch resolved {
	case ValueLogBlockLZ4:
		return valuelog.BlockCodecLZ4
	case ValueLogBlockZSTD:
		return valuelog.BlockCodecZSTD
	case ValueLogBlockMinLZ:
		return valuelog.BlockCodecMinLZ
	default:
		return valuelog.BlockCodecSnappy
	}
}

func dbCompressionModeToPolicy(mode ValueLogCompressionMode) compresspolicy.CompressionMode {
	switch mode {
	case ValueLogCompressionOff:
		return compresspolicy.ModeOff
	case ValueLogCompressionBlock:
		return compresspolicy.ModeBlock
	case ValueLogCompressionDict:
		return compresspolicy.ModeDict
	case ValueLogCompressionAuto:
		return compresspolicy.ModeAuto
	default:
		return compresspolicy.ModeDefault
	}
}

func dbAutoPolicyToPolicy(policy ValueLogAutoPolicy) compresspolicy.AutoPolicy {
	switch policy {
	case ValueLogAutoThroughput:
		return compresspolicy.AutoPolicyThroughput
	case ValueLogAutoSize:
		return compresspolicy.AutoPolicySize
	default:
		return compresspolicy.AutoPolicyBalanced
	}
}

func dbDurabilityToPolicy(durability DurabilityMode) compresspolicy.DurabilitySensitivity {
	switch durability {
	case DurabilityDurable:
		return compresspolicy.DurabilityStrictFsync
	case DurabilityWALOnRelaxed:
		return compresspolicy.DurabilityRelaxed
	default:
		return compresspolicy.DurabilityNoFsync
	}
}

func compresspolicyIntentFromOptions(
	tier compresspolicy.LifecycleTier,
	goal CompressionGoal,
	durability DurabilityMode,
	compression ValueLogCompressionMode,
	autoPolicy ValueLogAutoPolicy,
	configured ValueLogBlockCodec,
	allowOuterLeafZSTD bool,
	disableGenerational bool,
) compresspolicy.Intent {
	hasMode := compression != 0 && compression != ValueLogCompressionAuto
	hasBlockCodec := configured != ValueLogBlockAuto
	hasAutoPolicy := autoPolicy != ValueLogAutoBalanced
	var blockCodec valuelog.BlockCodec
	if hasBlockCodec {
		blockCodec = valuelogBlockCodecFromDB(configured)
	}
	return compresspolicy.Intent{
		Goal:       compresspolicy.CompressionGoal(goal),
		Tier:       tier,
		Durability: dbDurabilityToPolicy(durability),
		Override: compresspolicy.ExplicitOverride{
			HasMode:             hasMode,
			Mode:                dbCompressionModeToPolicy(compression),
			HasBlockCodec:       hasBlockCodec,
			BlockCodec:          blockCodec,
			HasAutoPolicy:       hasAutoPolicy,
			AutoPolicy:          dbAutoPolicyToPolicy(autoPolicy),
			AllowOuterLeafZSTD:  allowOuterLeafZSTD,
			DisableGenerational: disableGenerational,
		},
	}
}

func (db *DB) effectiveValueLogCompression() ValueLogCompressionMode {
	if db.valueLogModeInherited {
		return ValueLogCompressionAuto
	}
	return db.valueLogCompression
}

func (db *DB) effectiveValueLogBlockCodec() ValueLogBlockCodec {
	if db.valueLogBlockCodecInherited {
		return ValueLogBlockAuto
	}
	return db.valueLogBlockCodec
}

func (db *DB) effectiveValueLogAutoPolicy() ValueLogAutoPolicy {
	if db.valueLogAutoPolicyInherited {
		return ValueLogAutoBalanced
	}
	return db.valueLogAutoPolicy
}

func (db *DB) compressPolicyIntent(tier compresspolicy.LifecycleTier) compresspolicy.Intent {
	if db == nil {
		return compresspolicy.Intent{Tier: tier}
	}
	intent := compresspolicyIntentFromOptions(
		tier,
		db.valueLogCompressionGoal,
		db.durability,
		db.effectiveValueLogCompression(),
		db.effectiveValueLogAutoPolicy(),
		db.effectiveValueLogBlockCodec(),
		db.allowOuterLeafZSTD,
		db.valueLogGenerationPolicy == ValueLogGenerationOff,
	)
	intent.BalanceProfile = compresspolicy.BalanceProfile(db.valueLogBalanceProfile)
	if hint, ok := zstdPolicyHintFromEncoderLevel(db.valueLogBlockZSTDLevel); ok {
		intent.Override.HasBlockZSTDLevel = true
		intent.Override.BlockZSTDLevel = hint
	}
	applyCompressionPolicyConfig(&intent, db.valueLogPolicyConfig)
	return intent
}

func valueLogBlockCodecForOptionsAndTier(
	tier compresspolicy.LifecycleTier,
	goal CompressionGoal,
	durability DurabilityMode,
	compression ValueLogCompressionMode,
	autoPolicy ValueLogAutoPolicy,
	configured ValueLogBlockCodec,
	disableGenerational bool,
) valuelog.BlockCodec {
	intent := compresspolicyIntentFromOptions(
		tier,
		goal,
		durability,
		compression,
		autoPolicy,
		configured,
		false,
		disableGenerational,
	)
	dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return valuelogBlockCodecFromDB(configured)
	}
	return dec.Codec
}

func valueLogRewriteBlockCodecForOptions(
	goal CompressionGoal,
	durability DurabilityMode,
	compression ValueLogCompressionMode,
	autoPolicy ValueLogAutoPolicy,
	configured ValueLogBlockCodec,
	disableGenerational bool,
) valuelog.BlockCodec {
	return valueLogBlockCodecForOptionsAndTier(
		compresspolicy.TierGen1WarmRewrite,
		goal,
		durability,
		compression,
		autoPolicy,
		configured,
		disableGenerational,
	)
}

func valueLogRewriteBlockCodecFromOptions(compression ValueLogCompressionMode, autoPolicy ValueLogAutoPolicy, configured ValueLogBlockCodec) valuelog.BlockCodec {
	return valueLogRewriteBlockCodecForOptions(CompressionGoalAuto, DurabilityWALOffRelaxed, compression, autoPolicy, configured, false)
}

func (db *DB) valueLogBlockCodecForTier(tier compresspolicy.LifecycleTier) valuelog.BlockCodec {
	if db == nil {
		return valuelog.BlockCodecSnappy
	}
	dec := compresspolicy.Resolve(db.compressPolicyIntent(tier), compresspolicy.StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return valuelogBlockCodecFromDB(db.valueLogBlockCodec)
	}
	return dec.Codec
}

func (db *DB) valueLogRewriteBlockCodec() valuelog.BlockCodec {
	return db.valueLogBlockCodecForTier(compresspolicy.TierGen1WarmRewrite)
}

func zstdEncoderLevelFromPolicy(level compresspolicy.ZSTDLevelHint) zstd.EncoderLevel {
	switch level {
	case compresspolicy.ZSTDLevelDefault:
		return zstd.SpeedDefault
	case compresspolicy.ZSTDLevelBetter:
		return zstd.SpeedBetterCompression
	case compresspolicy.ZSTDLevelBest:
		return zstd.SpeedBestCompression
	default:
		return zstd.SpeedFastest
	}
}

func zstdPolicyHintFromEncoderLevel(level zstd.EncoderLevel) (compresspolicy.ZSTDLevelHint, bool) {
	switch level {
	case zstd.SpeedFastest:
		return compresspolicy.ZSTDLevelFastest, true
	case zstd.SpeedDefault:
		return compresspolicy.ZSTDLevelDefault, true
	case zstd.SpeedBetterCompression:
		return compresspolicy.ZSTDLevelBetter, true
	case zstd.SpeedBestCompression:
		return compresspolicy.ZSTDLevelBest, true
	default:
		return compresspolicy.ZSTDLevelFastest, false
	}
}

func allowRewriteDictForIntent(intent compresspolicy.Intent) bool {
	return compresspolicy.AllowsDict(intent)
}

func allowValueRewriteDictForIntent(intent compresspolicy.Intent) bool {
	if !compresspolicy.AllowsDict(intent) {
		return false
	}
	if intent.Goal == compresspolicy.GoalAuto &&
		intent.Override.HasMode &&
		intent.Override.Mode == compresspolicy.ModeBlock {
		return false
	}
	return true
}

func (db *DB) valueLogRewriteTargetCodecIsZSTD() bool {
	return db.valueLogRewriteTargetCodecIsZSTDForTier(compresspolicy.TierGen1WarmRewrite)
}

func (db *DB) valueLogRewriteTargetCodecIsZSTDForTier(tier compresspolicy.LifecycleTier) bool {
	if db == nil {
		return false
	}
	return compresspolicy.TargetCodecIsZSTD(db.compressPolicyIntent(effectiveRewriteTier(tier)))
}

func valueLogFileHasMinLZFrames(ctx context.Context, f *valuelog.File) (bool, error) {
	return valueLogFileHasMinLZFramesWithSize(ctx, f, -1)
}

func valueLogFileHasMinLZFramesWithSize(ctx context.Context, f *valuelog.File, knownSize int64) (bool, error) {
	if f == nil || f.IsRemote() {
		return false, nil
	}
	if has, known := f.CachedSealedHasMinLZ(); known {
		return has, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	epoch, cacheable := f.SealedCodecEpoch()
	r := f.ReaderAt()
	if r == nil {
		return false, nil
	}
	size := knownSize
	if size < 0 {
		size = fileSize(f)
	}
	has, complete, err := valuelog.ReaderAtHasBlockCodecFramesContext(ctx, r, size, valuelog.BlockCodecMinLZ)
	if err != nil {
		return false, err
	}
	if complete && cacheable {
		f.SetCachedSealedHasMinLZIfEpoch(epoch, has)
	}
	return has, nil
}

func sealedPromotionVerdictFromAction(action compresspolicy.PromotionAction) valuelog.SealedPromotionVerdict {
	switch action {
	case compresspolicy.PromotionUpgrade:
		return valuelog.SealedPromotionUpgrade
	case compresspolicy.PromotionKeepCurrent:
		return valuelog.SealedPromotionKeepCurrent
	case compresspolicy.PromotionKeepMinLZ:
		return valuelog.SealedPromotionKeepMinLZ
	case compresspolicy.PromotionEmitRaw:
		return valuelog.SealedPromotionEmitRaw
	default:
		return valuelog.SealedPromotionUnknown
	}
}

func promotionDecisionFromSealedVerdict(verdict valuelog.SealedPromotionVerdict, intent compresspolicy.Intent) compresspolicy.PromotionDecision {
	enabled, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	if !enabled {
		return compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionEmitRaw,
			SkipReason:  compresspolicy.PromotionSkipPolicyDisabled,
			TargetCodec: valuelog.BlockCodecNone,
		}
	}
	switch verdict {
	case valuelog.SealedPromotionUpgrade:
		return compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionUpgrade,
			SkipReason:      compresspolicy.PromotionSkipNone,
			TargetCodec:     targetCodec,
			TargetZSTDLevel: targetLevel,
			ShouldRewrite:   true,
		}
	case valuelog.SealedPromotionKeepMinLZ:
		return compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionKeepMinLZ,
			SkipReason:      compresspolicy.PromotionSkipParetoOptimal,
			TargetCodec:     valuelog.BlockCodecMinLZ,
			TargetZSTDLevel: targetLevel,
		}
	case valuelog.SealedPromotionEmitRaw:
		return compresspolicy.PromotionDecision{
			Action:         compresspolicy.PromotionEmitRaw,
			SkipReason:     compresspolicy.PromotionSkipIncompressible,
			TargetCodec:    valuelog.BlockCodecNone,
			Incompressible: true,
		}
	case valuelog.SealedPromotionKeepCurrent:
		return compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionKeepCurrent,
			SkipReason:      compresspolicy.PromotionSkipAlreadyOptimal,
			TargetCodec:     targetCodec,
			TargetZSTDLevel: targetLevel,
		}
	case valuelog.SealedPromotionNoSamples:
		return compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionKeepCurrent,
			SkipReason:      compresspolicy.PromotionSkipNoSamples,
			TargetCodec:     targetCodec,
			TargetZSTDLevel: targetLevel,
		}
	default:
		return compresspolicy.PromotionDecision{
			Action:          compresspolicy.PromotionKeepCurrent,
			SkipReason:      compresspolicy.PromotionSkipNoSamples,
			TargetCodec:     targetCodec,
			TargetZSTDLevel: targetLevel,
		}
	}
}

// RewriteCompetitionDecision combines the #658 candidate competition result,
// #661 frame-geometry decision, compatible PromotionDecision, and the 5 shared
// bounded decision counters (requested_intent, effective_intent, winner_codec,
// skip_reason, holdoff_active) for one offline rewrite source segment.
//
// Keep and payback rules:
//   - Keep-as-is (IsIncumbent) is always included with its exact on-disk stored
//     bytes when legal for the effective intent and stream.
//   - A source segment is retained (KeepSource=true, PromotionKeepCurrent) when
//     it wins OR when the best challenger falls within hysteresis — a winning
//     source is never re-encoded solely to change its codec label.
//   - Raw is selected when no compressed candidate clears MinCompressibilitySave
//     or when the sample is empirically incompressible.
//   - Every eligible legal block encoding (Snappy, LZ4, MinLZ, ZSTD, and
//     4-byte-aligned ZSTDByteSplit4) competes over bounded samples without
//     training fresh dictionaries.
type RewriteCompetitionDictCandidate struct {
	Codec              valuelog.BlockCodec
	ZSTDLevel          compresspolicy.ZSTDLevelHint
	DictID             uint64
	Dict               []byte
	AmortizedDictBytes int64
}

// RewriteCompetitionOptions configures optional dictionary lookup, dictionary
// competition candidates, EWMA calibrator, and cohort size for
// evaluateReaderAtRewriteCompetitionWithOptions. Live dict-candidate wiring
// for the online/leaf rewrite loops is deferred to CP5/CP9a.
type RewriteCompetitionOptions struct {
	DictLookup     func(dictID uint64) ([]byte, error)
	DictCandidates []RewriteCompetitionDictCandidate
	Calibrator     *compresspolicy.Calibrator
	CohortRawBytes int64
}

type RewriteCompetitionDecision struct {
	Promotion       compresspolicy.PromotionDecision
	Competition     compresspolicy.CompetitionResult
	Geometry        valuelog.FrameGeometryDecision
	Counters        compresspolicy.BoundedDecisionCounters
	WinnerCodec     valuelog.BlockCodec
	WinnerDictID    uint64
	WinnerZSTDLevel compresspolicy.ZSTDLevelHint
	KeepSource      bool
	SampledFrames   int
	RawBytes        int64
	ProbesRun       int
}

func rewriteCompetitionObjective(intent compresspolicy.Intent) compresspolicy.CompetitionObjective {
	prof, _ := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDefault)
	if intent.Tier == compresspolicy.TierColdCompact && intent.Goal == compresspolicy.GoalWriteSpeed && intent.Override.DisableGenerational {
		return compresspolicy.ObjectiveNetBytesCold
	}
	switch prof {
	case compresspolicy.BalanceOff, compresspolicy.BalanceReadLatency, compresspolicy.BalanceFastestPreferSpeed:
		return compresspolicy.ObjectiveThroughputHot
	case compresspolicy.BalanceBestCompressionBoundedSlow, compresspolicy.BalanceReadHeavyFullSection:
		return compresspolicy.ObjectiveNetBytesCold
	default:
		return compresspolicy.ObjectiveBalanced
	}
}

func amortizedDictBytesForSample(dictLen int, sampleRawBytes, cohortRawBytes int64) int64 {
	if dictLen <= 0 || sampleRawBytes <= 0 {
		return 0
	}
	if cohortRawBytes <= 0 || cohortRawBytes <= sampleRawBytes {
		return int64(dictLen)
	}
	num := int64(dictLen) * sampleRawBytes
	if sampleRawBytes > 0 && num/sampleRawBytes != int64(dictLen) {
		q := int64(math.Ceil(float64(dictLen) * (float64(sampleRawBytes) / float64(cohortRawBytes))))
		if q < 1 {
			return 1
		}
		return q
	}
	q := num / cohortRawBytes
	if num%cohortRawBytes != 0 {
		q++
	}
	if q < 1 {
		q = 1
	}
	return q
}

func rewriteDictEncoderLevelFromCandidate(level compresspolicy.ZSTDLevelHint) zstd.EncoderLevel {
	return zstdEncoderLevelFromPolicy(level)
}

func evaluateReaderAtRewriteCompetition(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	intent compresspolicy.Intent,
	stream compresspolicy.StreamClass,
) (RewriteCompetitionDecision, bool, bool, error) {
	return evaluateReaderAtRewriteCompetitionWithOptions(ctx, r, size, intent, stream, RewriteCompetitionOptions{})
}

func evaluateReaderAtRewriteCompetitionWithOptions(
	ctx context.Context,
	r io.ReaderAt,
	size int64,
	intent compresspolicy.Intent,
	stream compresspolicy.StreamClass,
	opts RewriteCompetitionOptions,
) (RewriteCompetitionDecision, bool, bool, error) {
	if stream != compresspolicy.StreamValueVLog && stream != compresspolicy.StreamLeafVLog && stream != compresspolicy.StreamWAL && stream != compresspolicy.StreamColumn {
		stream = intent.Stream
	}
	intent.Stream = stream
	obj := rewriteCompetitionObjective(intent)
	_, spec := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDefault)
	baseDec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	enabled, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	if !enabled || targetCodec == valuelog.BlockCodecNone {
		res, _ := compresspolicy.CompeteCandidates(intent, stream, obj, compresspolicy.CompetitionLimits{}, 0, nil)
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:      compresspolicy.PromotionEmitRaw,
				SkipReason:  compresspolicy.PromotionSkipPolicyDisabled,
				TargetCodec: valuelog.BlockCodecNone,
			},
			Competition: res,
			Counters:    res.Counters,
			WinnerCodec: valuelog.BlockCodecNone,
		}, true, true, nil
	}
	if r == nil || size <= 0 {
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionKeepCurrent,
				SkipReason:      compresspolicy.PromotionSkipNoSamples,
				TargetCodec:     targetCodec,
				TargetZSTDLevel: targetLevel,
			},
			Counters: compresspolicy.BoundedDecisionCounters{
				RequestedIntent: intent.Goal.String(),
				EffectiveIntent: stream.String(),
				WinnerCodec:     "keep",
				SkipReason:      compresspolicy.PromotionSkipNoSamples.String(),
			},
			WinnerCodec: targetCodec,
			KeepSource:  true,
		}, false, true, nil
	}

	// Build a single deduplicated candidate slice for CP2's timed probe.
	probeCands := make([]valuelog.PromotionProbeCandidate, 0, 8+len(opts.DictCandidates))
	candMeta := make([]struct {
		id                 compresspolicy.CandidateID
		amortizedDictBytes int64
		dictID             uint64
		hasDict            bool
	}, 0, 8+len(opts.DictCandidates))
	addProbeCand := func(codec valuelog.BlockCodec, level compresspolicy.ZSTDLevelHint, dictID uint64, dict []byte, amortizedDict int64) {
		zLevel := zstdEncoderLevelFromPolicy(level)
		if !compresspolicy.IsZSTDCodec(codec) && dictID == 0 {
			level = compresspolicy.ZSTDLevelFastest
			zLevel = zstd.SpeedFastest
		}
		for _, existing := range probeCands {
			if existing.Codec == codec && existing.ZSTDLevel == zLevel && existing.DictID == dictID {
				return
			}
		}
		probeCands = append(probeCands, valuelog.PromotionProbeCandidate{
			Codec:     codec,
			ZSTDLevel: zLevel,
			DictID:    dictID,
			Dict:      dict,
		})
		candMeta = append(candMeta, struct {
			id                 compresspolicy.CandidateID
			amortizedDictBytes int64
			dictID             uint64
			hasDict            bool
		}{
			id: compresspolicy.CandidateID{
				Codec:     codec,
				ZSTDLevel: level,
				IsDict:    dictID != 0,
			},
			amortizedDictBytes: amortizedDict,
			dictID:             dictID,
			hasDict:            dictID != 0 && len(dict) > 0,
		})
	}

	// Always include Raw and MinLZ baselines.
	addProbeCand(valuelog.BlockCodecNone, compresspolicy.ZSTDLevelFastest, 0, nil, 0)
	addProbeCand(valuelog.BlockCodecMinLZ, compresspolicy.ZSTDLevelFastest, 0, nil, 0)

	// Primary policy target codec (e.g. ZSTD@Better or ZSTD@Default).
	if targetCodec != valuelog.BlockCodecNone && targetCodec != valuelog.BlockCodecMinLZ {
		level := compresspolicy.ZSTDLevelFastest
		if compresspolicy.IsZSTDCodec(targetCodec) {
			level = targetLevel
		}
		addProbeCand(targetCodec, level, 0, nil, 0)
	}

	// Additional legal block encodings across all goals/tiers/streams.
	extraCodecs := [4]valuelog.BlockCodec{
		valuelog.BlockCodecZSTDByteSplit4,
		valuelog.BlockCodecZSTD,
		valuelog.BlockCodecLZ4,
		valuelog.BlockCodecSnappy,
	}
	for _, extra := range extraCodecs {
		id := compresspolicy.CandidateID{Codec: extra, ZSTDLevel: targetLevel}
		// Defer ByteSplit4 alignment filtering until probe.AvgRecordBytes is known.
		probeCheckBytes := int64(0)
		if extra == valuelog.BlockCodecZSTDByteSplit4 {
			probeCheckBytes = 4
		}
		if compresspolicy.IsCandidateLegalForStream(intent, stream, id, probeCheckBytes, false) != compresspolicy.CandidateExcludeNone {
			continue
		}
		level := compresspolicy.ZSTDLevelFastest
		if compresspolicy.IsZSTDCodec(extra) {
			level = targetLevel
		}
		addProbeCand(extra, level, 0, nil, 0)
	}

	// Optional available dictionary candidates with real COW legality and amortization.
	if compresspolicy.AllowsDict(intent) {
		for _, dc := range opts.DictCandidates {
			if dc.DictID == 0 || len(dc.Dict) == 0 {
				continue
			}
			dictCodec := dc.Codec
			if dictCodec == valuelog.BlockCodecNone {
				dictCodec = valuelog.BlockCodecZSTD
			}
			level := dc.ZSTDLevel
			if dictCodec == valuelog.BlockCodecZSTD && level == 0 {
				level = targetLevel
			}
			id := compresspolicy.CandidateID{Codec: dictCodec, ZSTDLevel: level, IsDict: true}
			if compresspolicy.IsCandidateLegalForStream(intent, stream, id, 0, true) != compresspolicy.CandidateExcludeNone {
				continue
			}
			addProbeCand(dictCodec, level, dc.DictID, dc.Dict, dc.AmortizedDictBytes)
		}
	}

	probe, err := valuelog.ProbeSegmentWithOptionsContext(
		ctx,
		r,
		size,
		valuelog.PromotionProbeOptions{
			TargetCodec:           targetCodec,
			TargetZSTDLevel:       zstdEncoderLevelFromPolicy(targetLevel),
			MaxSampleFrames:       valuelog.DefaultPromotionProbeMaxFrames,
			MaxSampleRawBytes:     valuelog.DefaultPromotionProbeMaxRawBytes,
			TargetRegroupRawBytes: baseDec.TargetFrameBytes,
			MaxRegroupK:           baseDec.MaxFrameK,
			DictLookup:            opts.DictLookup,
			Candidates:            probeCands,
		},
	)
	if err != nil {
		return RewriteCompetitionDecision{}, false, false, err
	}
	probesRun := 1
	if probe.SampledFrames == 0 || probe.RawBytes <= 0 {
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionKeepCurrent,
				SkipReason:      compresspolicy.PromotionSkipNoSamples,
				TargetCodec:     targetCodec,
				TargetZSTDLevel: targetLevel,
			},
			Counters: compresspolicy.BoundedDecisionCounters{
				RequestedIntent: intent.Goal.String(),
				EffectiveIntent: stream.String(),
				WinnerCodec:     "keep",
				SkipReason:      compresspolicy.PromotionSkipNoSamples.String(),
			},
			WinnerCodec: targetCodec,
			KeepSource:  true,
			ProbesRun:   probesRun,
		}, false, probe.Complete, nil
	}

	cal := opts.Calibrator
	if cal == nil && intent.CalibrationMode != compresspolicy.CalibrationDeterministicPriors {
		cal = compresspolicy.DefaultCalibrator()
	}
	cohortBytes := opts.CohortRawBytes
	if cohortBytes <= 0 {
		cohortBytes = size
	}
	if cohortBytes < probe.RawBytes {
		cohortBytes = probe.RawBytes
	}

	mixedRawIncumbent := probe.CurrentCodec == valuelog.BlockCodecNone &&
		probe.CurrentStoredBytes > 0 &&
		probe.CurrentStoredBytes < probe.RawBytes

	obsList := make([]compresspolicy.CandidateObservation, 0, len(probe.Candidates)+1)
	obsMeta := make([]struct {
		dictID uint64
	}, 0, len(probe.Candidates)+1)
	incumbentIdx := -1
	var incEncNs, incDecNs int64

	for i, cr := range probe.Candidates {
		if i >= len(candMeta) {
			break
		}
		meta := candMeta[i]
		// Skip ZSTDByteSplit4 on non-4-byte-aligned average records.
		if !meta.id.IsDict && meta.id.Codec == valuelog.BlockCodecZSTDByteSplit4 && (probe.AvgRecordBytes < 4 || probe.AvgRecordBytes&3 != 0) {
			continue
		}
		if cr.ErrorCount > 0 && cr.TrialCount == 0 {
			continue
		}
		// Feed measured timings into the live EWMA calibrator (no-op in deterministic mode).
		if cal != nil && intent.CalibrationMode != compresspolicy.CalibrationDeterministicPriors && cal.Mode() == compresspolicy.CalibrationLiveEWMA && probe.RawBytes >= compresspolicy.CalibratorMinSampleBytes {
			if cr.EncodeNs > 0 {
				cal.ObserveEncode(meta.id, probe.RawBytes, cr.EncodeNs)
			}
			if cr.DecodeNs > 0 {
				cal.ObserveDecode(meta.id, probe.RawBytes, cr.DecodeNs)
			}
		}
		amortized := meta.amortizedDictBytes
		if meta.hasDict && amortized <= 0 {
			amortized = amortizedDictBytesForSample(len(probeCands[i].Dict), probe.RawBytes, cohortBytes)
		}
		encNs := cr.EncodeNs
		decNs := cr.DecodeNs
		// When ProbeSegmentWithOptionsContext reuses on-disk sizes (e.g. all-MinLZ
		// source frames) without timing, fill calibrated priors so the baseline and
		// incumbent are not dropped by validateCandidateObservationIntrinsic.
		if !meta.id.IsRaw() && cr.StoredBytes > 0 && probe.RawBytes > 0 && (encNs <= 0 || decNs <= 0) {
			priorEncKiB, priorDecKiB := cal.EffectiveCosts(meta.id, probe.RawBytes)
			if encNs <= 0 && priorEncKiB > 0 {
				encNs = int64(math.Ceil(float64(probe.RawBytes) * priorEncKiB / 1024.0))
			}
			if decNs <= 0 && priorDecKiB > 0 {
				decNs = int64(math.Ceil(float64(probe.RawBytes) * priorDecKiB / 1024.0))
			}
		}
		isInc := meta.id.IsRaw() && probe.CurrentCodec == valuelog.BlockCodecNone && !mixedRawIncumbent
		if !meta.id.IsDict && meta.id.Codec == probe.CurrentCodec {
			incEncNs = encNs
			incDecNs = decNs
		}
		obs := compresspolicy.CandidateObservation{
			ID:                 meta.id,
			RawBytes:           probe.RawBytes,
			StoredPayloadBytes: cr.StoredBytes,
			AmortizedDictBytes: amortized,
			EncodeNs:           encNs,
			DecodeNs:           decNs,
			SampleCount:        uint64(probe.SampledFrames),
			DictAvailable:      meta.hasDict,
			IsIncumbent:        isInc,
		}
		if isInc {
			incumbentIdx = len(obsList)
		}
		obsList = append(obsList, obs)
		obsMeta = append(obsMeta, struct{ dictID uint64 }{dictID: meta.dictID})
	}

	// Include keep-as-is incumbent separately from same-codec challengers.
	if probe.CurrentCodec != valuelog.BlockCodecNone && probe.CurrentStoredBytes > 0 {
		incLevel := compresspolicy.ZSTDLevelFastest
		if compresspolicy.IsZSTDCodec(probe.CurrentCodec) && targetLevel == compresspolicy.ZSTDLevelFastest {
			incLevel = compresspolicy.ZSTDLevelDefault
		}
		incumbentIdx = len(obsList)
		obsList = append(obsList, compresspolicy.CandidateObservation{
			ID:                 compresspolicy.CandidateID{Codec: probe.CurrentCodec, ZSTDLevel: incLevel},
			RawBytes:           probe.RawBytes,
			StoredPayloadBytes: probe.CurrentStoredBytes,
			EncodeNs:           incEncNs,
			DecodeNs:           incDecNs,
			SampleCount:        uint64(probe.SampledFrames),
			IsIncumbent:        true,
		})
		obsMeta = append(obsMeta, struct{ dictID uint64 }{dictID: 0})
	}

	lim := compresspolicy.CompetitionLimits{
		MaxReadAmpFactor:       spec.MaxReadAmpFactor,
		MaxDecodeNsPerByte:     spec.MaxDecodeNsPerByte,
		MinCompressibilitySave: spec.MinCompressibilitySave,
		HysteresisMargin:       spec.HysteresisMargin,
	}
	if lim.MinCompressibilitySave <= 0 {
		lim.MinCompressibilitySave = compresspolicy.PromotionMinCompressibilitySave
	}
	if lim.HysteresisMargin <= 0 {
		if obj == compresspolicy.ObjectiveNetBytesCold {
			lim.HysteresisMargin = compresspolicy.DefaultColdHysteresisMargin
		} else {
			lim.HysteresisMargin = compresspolicy.DefaultHotHysteresisMargin
		}
	}

	comp, err := compresspolicy.CompeteCandidates(intent, stream, obj, lim, 0, obsList)
	if err != nil {
		return RewriteCompetitionDecision{}, false, false, err
	}

	winnerCodec := comp.Winner.Codec
	if comp.Winner.IsRaw() {
		winnerCodec = valuelog.BlockCodecNone
	}
	var winnerDictID uint64
	if comp.WinnerIndex >= 0 && comp.WinnerIndex < len(obsMeta) {
		winnerDictID = obsMeta[comp.WinnerIndex].dictID
	}

	extraSaveFrac := 0.0
	if probe.CurrentStoredBytes > 0 && comp.NetStoredBytes < probe.CurrentStoredBytes {
		extraSaveFrac = float64(probe.CurrentStoredBytes-comp.NetStoredBytes) / float64(probe.CurrentStoredBytes)
	}
	promo := compresspolicy.PromotionDecision{
		TargetCodec:     winnerCodec,
		TargetZSTDLevel: comp.Winner.ZSTDLevel,
		ExtraSaveFrac:   extraSaveFrac,
	}
	keepSource := false
	wonIncumbent := comp.KeptIncumbent || (incumbentIdx >= 0 && comp.WinnerIndex == incumbentIdx)
	mixedKeepBetter := false
	mixedKeepReason := compresspolicy.PromotionSkipAlreadyOptimal
	mixedKeepCounterReason := "already_optimal"
	if mixedRawIncumbent {
		if comp.Winner.IsRaw() || comp.NetStoredBytes >= probe.CurrentStoredBytes {
			mixedKeepBetter = true
		} else if extraSaveFrac <= lim.HysteresisMargin {
			mixedKeepBetter = true
			mixedKeepReason = compresspolicy.PromotionSkipParetoOptimal
			mixedKeepCounterReason = "within_hysteresis"
		}
	}
	switch {
	case mixedKeepBetter:
		promo.Action = compresspolicy.PromotionKeepCurrent
		promo.TargetCodec = probe.CurrentCodec
		promo.TargetZSTDLevel = targetLevel
		promo.SkipReason = mixedKeepReason
		winnerCodec = probe.CurrentCodec
		winnerDictID = 0
		keepSource = true
		comp.KeptIncumbent = true
		comp.NetStoredBytes = probe.CurrentStoredBytes
		comp.NetRatio = float64(probe.CurrentStoredBytes) / float64(probe.RawBytes)
		comp.SkipReason = mixedKeepCounterReason
		comp.Counters.WinnerCodec = "keep"
		comp.Counters.SkipReason = mixedKeepCounterReason
	case comp.Winner.IsRaw():
		promo.Action = compresspolicy.PromotionEmitRaw
		promo.TargetCodec = valuelog.BlockCodecNone
		promo.Incompressible = probe.MinLZBytes >= probe.RawBytes
		if promo.Incompressible {
			promo.SkipReason = compresspolicy.PromotionSkipIncompressible
		} else {
			promo.SkipReason = compresspolicy.PromotionSkipParetoOptimal
		}
		if probe.CurrentCodec == valuelog.BlockCodecNone {
			keepSource = true
		} else {
			promo.ShouldRewrite = true
		}
	case wonIncumbent:
		promo.Action = compresspolicy.PromotionKeepCurrent
		promo.TargetCodec = probe.CurrentCodec
		winnerDictID = 0
		keepSource = true
		if comp.SkipReason == "within_hysteresis" {
			promo.SkipReason = compresspolicy.PromotionSkipParetoOptimal
		} else {
			promo.SkipReason = compresspolicy.PromotionSkipAlreadyOptimal
		}
	case winnerCodec == valuelog.BlockCodecMinLZ && targetCodec != valuelog.BlockCodecMinLZ:
		promo.Action = compresspolicy.PromotionKeepMinLZ
		promo.TargetCodec = valuelog.BlockCodecMinLZ
	default:
		promo.Action = compresspolicy.PromotionUpgrade
		promo.TargetCodec = winnerCodec
		promo.ShouldRewrite = true
		promo.SkipReason = compresspolicy.PromotionSkipNone
	}

	// Compute frame geometry from the finalized winner and ratio across ALL goals.
	geomRecords := probe.TotalRecords
	if geomRecords <= 0 {
		geomRecords = probe.SampledFrames
	}
	geom := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
		Records:               geomRecords,
		RawPayloadBytes:       int(min(probe.RawBytes, int64(math.MaxInt/2))),
		TargetCompressedBytes: valuelog.NormalizeBlockTargetCompressedBytes(baseDec.TargetFrameBytes),
		ObservedRatio:         comp.NetRatio,
		Codec:                 winnerCodec,
		PointReadTrace:        intent.Goal == compresspolicy.GoalReadLatency || intent.Tier == compresspolicy.TierGen0HotValue || intent.Access == compresspolicy.AccessPointRead,
		MaxDecodedBytes:       baseDec.TargetFrameBytes,
		IncumbentK:            0,
	})

	return RewriteCompetitionDecision{
		Promotion:       promo,
		Competition:     comp,
		Geometry:        geom,
		Counters:        comp.Counters,
		WinnerCodec:     winnerCodec,
		WinnerDictID:    winnerDictID,
		WinnerZSTDLevel: comp.Winner.ZSTDLevel,
		KeepSource:      keepSource,
		SampledFrames:   probe.SampledFrames,
		RawBytes:        probe.RawBytes,
		ProbesRun:       probesRun,
	}, true, probe.Complete, nil
}

func evaluateReaderAtPromotion(ctx context.Context, r io.ReaderAt, size int64, intent compresspolicy.Intent) (compresspolicy.PromotionDecision, bool, bool, error) {
	rwDec, probed, complete, err := evaluateReaderAtRewriteCompetition(ctx, r, size, intent, intent.Stream)
	if err != nil {
		return compresspolicy.PromotionDecision{}, false, false, err
	}
	return rwDec.Promotion, probed, complete, nil
}

const (
	sealedRewriteCounterModeWinnerNone uint8 = iota
	sealedRewriteCounterModeWinnerWithinHysteresis
	sealedRewriteCounterModeRawNoBeneficial
	sealedRewriteCounterModeKeepIncumbent
)

func normalizeRewriteCompetitionStream(intent compresspolicy.Intent, stream compresspolicy.StreamClass) (compresspolicy.Intent, compresspolicy.StreamClass) {
	if stream != compresspolicy.StreamValueVLog &&
		stream != compresspolicy.StreamLeafVLog &&
		stream != compresspolicy.StreamWAL &&
		stream != compresspolicy.StreamColumn {
		stream = intent.Stream
	}
	intent.Stream = stream
	return intent, stream
}

func sealedRewriteDecisionCacheKey(intent compresspolicy.Intent, stream compresspolicy.StreamClass) (uint32, bool) {
	intent, stream = normalizeRewriteCompetitionStream(intent, stream)
	if !intent.Goal.Valid() || !intent.BalanceProfile.Valid() {
		return 0, false
	}
	if intent.Tier > compresspolicy.TierColdCompact ||
		stream > compresspolicy.StreamColumn ||
		intent.Access > compresspolicy.AccessSequentialScan ||
		intent.Durability > compresspolicy.DurabilityStrictFsync {
		return 0, false
	}
	if intent.CalibrationMode != compresspolicy.CalibrationLiveEWMA &&
		intent.CalibrationMode != compresspolicy.CalibrationDeterministicPriors {
		return 0, false
	}
	if intent.ObjectiveOverrides != (compresspolicy.BalanceObjectiveOverrides{}) ||
		intent.Registry != nil ||
		intent.Calibrator != nil {
		return 0, false
	}
	ov := intent.Override
	if ov.DisableCOWDictLZ4 ||
		ov.DisableGenerational ||
		ov.AllowOuterLeafZSTD ||
		ov.DisableLeafHotMinLZ ||
		ov.HotValueLogMinLZ {
		return 0, false
	}
	if ov.HasAutoPolicy && ov.AutoPolicy != compresspolicy.AutoPolicyBalanced {
		return 0, false
	}
	modeBlockBit := uint32(0)
	if ov.HasMode {
		switch ov.Mode {
		case compresspolicy.ModeDefault, compresspolicy.ModeAuto:
		case compresspolicy.ModeBlock:
			modeBlockBit = 1
		default:
			// ModeDict, ModeOff (handled before cache), or unknown custom modes
			// fail closed rather than aliasing standard block/auto decisions.
			return 0, false
		}
	}
	hasCodecBit := uint32(0)
	codecBits := uint32(0)
	if ov.HasBlockCodec {
		if ov.BlockCodec > valuelog.BlockCodecMinLZ {
			return 0, false
		}
		hasCodecBit = 1
		codecBits = uint32(ov.BlockCodec) & 0x7
	}
	overridePin := modeBlockBit | (hasCodecBit << 1) | (codecBits << 2)
	calDetBit := uint32(0)
	if intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		calDetBit = 1
	}
	key := (uint32(intent.Tier) & 0x7) |
		((uint32(stream) & 0x3) << 3) |
		((uint32(intent.Goal) & 0x7) << 5) |
		((uint32(intent.BalanceProfile) & 0x7) << 8) |
		((uint32(intent.Access) & 0x3) << 11) |
		((uint32(intent.Durability) & 0x3) << 13) |
		((overridePin & 0x1F) << 15) |
		(calDetBit << 20)
	return key & valuelog.SealedRewritePolicyKeyMask, true
}

func buildSealedRewriteDecision(policyKey uint32, rwDec RewriteCompetitionDecision, probed bool) valuelog.SealedRewriteDecision {
	if !probed {
		return valuelog.SealedRewriteDecision{
			PolicyKey:       policyKey & valuelog.SealedRewritePolicyKeyMask,
			Probed:          false,
			Action:          uint8(rwDec.Promotion.Action),
			SkipReason:      uint8(rwDec.Promotion.SkipReason),
			KeepSource:      rwDec.KeepSource,
			WinnerCodec:     rwDec.WinnerCodec,
			WinnerZSTDLevel: uint8(rwDec.WinnerZSTDLevel),
			TargetZSTDLevel: uint8(rwDec.Promotion.TargetZSTDLevel),
		}
	}
	counterMode := sealedRewriteCounterModeWinnerNone
	switch {
	case rwDec.Counters.WinnerCodec == "keep":
		counterMode = sealedRewriteCounterModeKeepIncumbent
	case rwDec.Promotion.Action == compresspolicy.PromotionEmitRaw:
		counterMode = sealedRewriteCounterModeRawNoBeneficial
	case rwDec.Counters.SkipReason == "within_hysteresis":
		counterMode = sealedRewriteCounterModeWinnerWithinHysteresis
	}
	geomK := rwDec.Geometry.K
	if geomK < 0 {
		geomK = 0
	} else if geomK > valuelog.MaxFrameK {
		geomK = valuelog.MaxFrameK
	}
	return valuelog.SealedRewriteDecision{
		PolicyKey:       policyKey & valuelog.SealedRewritePolicyKeyMask,
		Probed:          true,
		Action:          uint8(rwDec.Promotion.Action),
		SkipReason:      uint8(rwDec.Promotion.SkipReason),
		ShouldRewrite:   rwDec.Promotion.ShouldRewrite,
		Incompressible:  rwDec.Promotion.Incompressible,
		KeepSource:      rwDec.KeepSource,
		WinnerCodec:     rwDec.WinnerCodec,
		WinnerZSTDLevel: uint8(rwDec.WinnerZSTDLevel),
		TargetZSTDLevel: uint8(rwDec.Promotion.TargetZSTDLevel),
		CounterMode:     counterMode,
		GeometryK:       uint8(geomK),
	}
}

func promotionDecisionFromSealedRewriteCache(cached valuelog.SealedRewriteDecision) compresspolicy.PromotionDecision {
	return compresspolicy.PromotionDecision{
		Action:          compresspolicy.PromotionAction(cached.Action),
		SkipReason:      compresspolicy.PromotionSkipReason(cached.SkipReason),
		TargetCodec:     cached.WinnerCodec,
		TargetZSTDLevel: compresspolicy.ZSTDLevelHint(cached.TargetZSTDLevel),
		ShouldRewrite:   cached.ShouldRewrite,
		Incompressible:  cached.Incompressible,
	}
}

func rewriteCompetitionDecisionFromSealedCache(
	cached valuelog.SealedRewriteDecision,
	intent compresspolicy.Intent,
	stream compresspolicy.StreamClass,
) RewriteCompetitionDecision {
	intent, stream = normalizeRewriteCompetitionStream(intent, stream)
	promo := promotionDecisionFromSealedRewriteCache(cached)
	if !cached.Probed {
		return RewriteCompetitionDecision{
			Promotion: promo,
			Counters: compresspolicy.BoundedDecisionCounters{
				RequestedIntent: intent.Goal.String(),
				EffectiveIntent: stream.String(),
				WinnerCodec:     "keep",
				SkipReason:      compresspolicy.PromotionSkipNoSamples.String(),
			},
			WinnerCodec:     cached.WinnerCodec,
			WinnerZSTDLevel: compresspolicy.ZSTDLevelHint(cached.WinnerZSTDLevel),
			KeepSource:      cached.KeepSource,
		}
	}
	obj := rewriteCompetitionObjective(intent)
	effObj := obj
	if effObj == compresspolicy.ObjectiveAuto {
		effObj = compresspolicy.ObjectiveBalanced
	}
	baseComp, _ := compresspolicy.CompeteCandidates(intent, stream, obj, compresspolicy.CompetitionLimits{}, 0, nil)
	winnerID := compresspolicy.CandidateID{
		Codec:     cached.WinnerCodec,
		ZSTDLevel: compresspolicy.ZSTDLevelHint(cached.WinnerZSTDLevel),
	}
	winnerLabel := winnerID.Name()
	skipLabel := "none"
	holdoffActive := false
	switch cached.CounterMode {
	case sealedRewriteCounterModeKeepIncumbent:
		winnerLabel = "keep"
		if promo.SkipReason == compresspolicy.PromotionSkipParetoOptimal {
			skipLabel = "within_hysteresis"
		} else {
			skipLabel = "already_optimal"
		}
	case sealedRewriteCounterModeRawNoBeneficial:
		winnerLabel = "raw"
		if cached.Incompressible &&
			intent.BalanceProfile == compresspolicy.BalanceAuto &&
			intent.ObjectiveOverrides == (compresspolicy.BalanceObjectiveOverrides{}) {
			skipLabel = "incompressible"
			holdoffActive = true
		} else {
			skipLabel = "no_beneficial_candidate"
		}
	case sealedRewriteCounterModeWinnerWithinHysteresis:
		skipLabel = "within_hysteresis"
	}
	counters := compresspolicy.BoundedDecisionCounters{
		RequestedIntent: baseComp.Counters.RequestedIntent,
		EffectiveIntent: baseComp.Counters.EffectiveIntent,
		WinnerCodec:     winnerLabel,
		SkipReason:      skipLabel,
		HoldoffActive:   holdoffActive,
	}
	return RewriteCompetitionDecision{
		Promotion: promo,
		Competition: compresspolicy.CompetitionResult{
			Winner:        winnerID,
			Objective:     effObj,
			KeptIncumbent: cached.KeepSource && promo.Action == compresspolicy.PromotionKeepCurrent,
			HoldoffActive: holdoffActive,
			SkipReason:    skipLabel,
			Counters:      counters,
		},
		Geometry: valuelog.FrameGeometryDecision{
			K:             int(cached.GeometryK),
			UsesMinLZSIMD: cached.WinnerCodec == valuelog.BlockCodecMinLZ,
		},
		Counters:        counters,
		WinnerCodec:     cached.WinnerCodec,
		WinnerZSTDLevel: compresspolicy.ZSTDLevelHint(cached.WinnerZSTDLevel),
		KeepSource:      cached.KeepSource,
		ProbesRun:       0,
	}
}

func evaluateValueLogFileRewriteCompetition(ctx context.Context, f *valuelog.File, intent compresspolicy.Intent, stream compresspolicy.StreamClass) (RewriteCompetitionDecision, bool, error) {
	intent, stream = normalizeRewriteCompetitionStream(intent, stream)
	enabled, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	if !enabled || targetCodec == valuelog.BlockCodecNone {
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:      compresspolicy.PromotionEmitRaw,
				SkipReason:  compresspolicy.PromotionSkipPolicyDisabled,
				TargetCodec: valuelog.BlockCodecNone,
			},
			WinnerCodec: valuelog.BlockCodecNone,
		}, true, nil
	}
	if f == nil || f.IsRemote() {
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionKeepCurrent,
				SkipReason:      compresspolicy.PromotionSkipNoSamples,
				TargetCodec:     targetCodec,
				TargetZSTDLevel: targetLevel,
			},
			WinnerCodec: targetCodec,
			KeepSource:  true,
		}, false, nil
	}
	decisionKey, decisionCacheable := sealedRewriteDecisionCacheKey(intent, stream)
	cacheKey := compresspolicy.PromotionCacheKey(intent)
	if decisionCacheable {
		if cached, known := f.CachedSealedRewriteDecision(decisionKey); known {
			return rewriteCompetitionDecisionFromSealedCache(cached, intent, stream), cached.Probed, nil
		}
		if !f.HasCachedSealedRewriteDecision() {
			if verdict, known := f.CachedSealedPromotion(cacheKey); known && verdict == valuelog.SealedPromotionNoSamples {
				return RewriteCompetitionDecision{
					Promotion:   promotionDecisionFromSealedVerdict(verdict, intent),
					WinnerCodec: targetCodec,
					KeepSource:  true,
				}, false, nil
			}
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RewriteCompetitionDecision{}, false, err
		}
	}
	epoch, cacheable := f.SealedCodecEpoch()
	r := f.ReaderAt()
	if r == nil {
		return RewriteCompetitionDecision{
			Promotion: compresspolicy.PromotionDecision{
				Action:          compresspolicy.PromotionKeepCurrent,
				SkipReason:      compresspolicy.PromotionSkipNoSamples,
				TargetCodec:     targetCodec,
				TargetZSTDLevel: targetLevel,
			},
			WinnerCodec: targetCodec,
			KeepSource:  true,
		}, false, nil
	}
	size := fileSize(f)
	rwDec, probed, complete, err := evaluateReaderAtRewriteCompetition(ctx, r, size, intent, stream)
	if err != nil {
		return RewriteCompetitionDecision{}, false, err
	}
	if complete && cacheable && decisionCacheable {
		if rwDec.WinnerDictID == 0 {
			f.SetCachedSealedRewriteDecisionIfEpoch(epoch, decisionKey, buildSealedRewriteDecision(decisionKey, rwDec, probed))
		}
		if !probed {
			f.SetCachedSealedPromotionIfEpoch(epoch, cacheKey, valuelog.SealedPromotionNoSamples)
		} else {
			v := sealedPromotionVerdictFromAction(rwDec.Promotion.Action)
			if rwDec.Promotion.Action == compresspolicy.PromotionUpgrade &&
				(rwDec.Promotion.TargetCodec != targetCodec || (compresspolicy.IsZSTDCodec(targetCodec) && rwDec.Promotion.TargetZSTDLevel != targetLevel)) {
				v = valuelog.SealedPromotionUnknown
			}
			if rwDec.Promotion.Action == compresspolicy.PromotionKeepCurrent && rwDec.Promotion.TargetCodec == valuelog.BlockCodecMinLZ {
				v = valuelog.SealedPromotionKeepMinLZ
			} else if rwDec.Promotion.Action == compresspolicy.PromotionKeepCurrent && rwDec.Promotion.TargetCodec != targetCodec {
				v = valuelog.SealedPromotionUnknown
			}
			if v != valuelog.SealedPromotionUnknown {
				f.SetCachedSealedPromotionIfEpoch(epoch, cacheKey, v)
			}
		}
	}
	return rwDec, probed, nil
}

func evaluateValueLogFilePromotion(ctx context.Context, f *valuelog.File, intent compresspolicy.Intent) (compresspolicy.PromotionDecision, bool, error) {
	if f != nil && !f.IsRemote() {
		if decisionKey, decisionCacheable := sealedRewriteDecisionCacheKey(intent, intent.Stream); decisionCacheable {
			if cached, known := f.CachedSealedRewriteDecision(decisionKey); known {
				return promotionDecisionFromSealedRewriteCache(cached), cached.Probed, nil
			}
			if !f.HasCachedSealedRewriteDecision() {
				cacheKey := compresspolicy.PromotionCacheKey(intent)
				if verdict, known := f.CachedSealedPromotion(cacheKey); known && verdict != valuelog.SealedPromotionUnknown {
					return promotionDecisionFromSealedVerdict(verdict, intent), verdict != valuelog.SealedPromotionNoSamples, nil
				}
			}
		}
	}
	rwDec, probed, err := evaluateValueLogFileRewriteCompetition(ctx, f, intent, intent.Stream)
	if err != nil {
		return compresspolicy.PromotionDecision{}, false, err
	}
	return rwDec.Promotion, probed, nil
}

func aggregatePromotionDecisions(decisions []compresspolicy.PromotionDecision, intent compresspolicy.Intent) (compresspolicy.PromotionDecision, bool) {
	if len(decisions) == 0 {
		return compresspolicy.PromotionDecision{}, false
	}
	if len(decisions) == 1 {
		return decisions[0], true
	}
	allEmitRaw := true
	allFastOrRaw := true
	var keepMinLZDecision compresspolicy.PromotionDecision
	hasKeepMinLZ := false
	for _, d := range decisions {
		if d.Action == compresspolicy.PromotionUpgrade {
			return d, true
		}
		if d.Action != compresspolicy.PromotionEmitRaw {
			allEmitRaw = false
		}
		if d.Action == compresspolicy.PromotionKeepMinLZ {
			if !hasKeepMinLZ {
				keepMinLZDecision = d
				hasKeepMinLZ = true
			}
		} else if d.Action != compresspolicy.PromotionEmitRaw {
			allFastOrRaw = false
		}
	}
	if allEmitRaw {
		return decisions[0], true
	}
	if allFastOrRaw && hasKeepMinLZ {
		return keepMinLZDecision, true
	}
	allSameEffective := true
	first := decisions[0]
	for _, d := range decisions[1:] {
		if d.Action != first.Action || d.TargetCodec != first.TargetCodec || d.TargetZSTDLevel != first.TargetZSTDLevel {
			allSameEffective = false
			break
		}
	}
	if allSameEffective {
		return first, true
	}
	_, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	return compresspolicy.PromotionDecision{
		Action:          compresspolicy.PromotionKeepCurrent,
		SkipReason:      compresspolicy.PromotionSkipAlreadyOptimal,
		TargetCodec:     targetCodec,
		TargetZSTDLevel: targetLevel,
	}, true
}

func evaluateValueLogFilesPromotionPerFile(ctx context.Context, files map[uint32]*valuelog.File, ids []uint32, intent compresspolicy.Intent) (map[uint32]compresspolicy.PromotionDecision, compresspolicy.PromotionDecision, bool, error) {
	if len(files) == 0 || len(ids) == 0 {
		return nil, compresspolicy.PromotionDecision{}, false, nil
	}
	perFile := make(map[uint32]compresspolicy.PromotionDecision, len(ids))
	decisions := make([]compresspolicy.PromotionDecision, 0, len(ids))
	for _, id := range ids {
		f := files[id]
		if f == nil || f.IsRemote() {
			continue
		}
		dec, probed, err := evaluateValueLogFilePromotion(ctx, f, intent)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, compresspolicy.PromotionDecision{}, false, err
			}
			continue
		}
		if probed {
			perFile[id] = dec
			decisions = append(decisions, dec)
		}
	}
	agg, ok := aggregatePromotionDecisions(decisions, intent)
	return perFile, agg, ok, nil
}

func evaluateValueLogFilesPromotion(ctx context.Context, files map[uint32]*valuelog.File, ids []uint32, intent compresspolicy.Intent) (compresspolicy.PromotionDecision, bool, error) {
	if len(files) == 0 || len(ids) == 0 {
		return compresspolicy.PromotionDecision{}, false, nil
	}
	var decisions []compresspolicy.PromotionDecision
	for _, id := range ids {
		f := files[id]
		if f == nil || f.IsRemote() {
			continue
		}
		dec, probed, err := evaluateValueLogFilePromotion(ctx, f, intent)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return compresspolicy.PromotionDecision{}, false, err
			}
			continue
		}
		if probed {
			decisions = append(decisions, dec)
			if dec.Action == compresspolicy.PromotionUpgrade {
				return dec, true, nil
			}
		}
	}
	dec, ok := aggregatePromotionDecisions(decisions, intent)
	return dec, ok, nil
}

func applyPromotionDecisionToRewriteWriter(w *rewriteWriter, baseDec compresspolicy.Decision, promo compresspolicy.PromotionDecision, probed bool, forLeaf bool) {
	if w == nil || !probed {
		return
	}
	switch promo.Action {
	case compresspolicy.PromotionUpgrade:
		if forLeaf {
			w.setLeafBlockCompression(true)
			w.leafBlockCodec = promo.TargetCodec
			w.leafBlockZSTDLevel = zstdEncoderLevelFromPolicy(promo.TargetZSTDLevel)
		} else {
			w.blockCompression = true
			w.blockCodec = promo.TargetCodec
			w.blockZSTDLevel = zstdEncoderLevelFromPolicy(promo.TargetZSTDLevel)
		}
	case compresspolicy.PromotionKeepMinLZ:
		if forLeaf {
			w.setLeafBlockCompression(true)
			w.leafBlockCodec = valuelog.BlockCodecMinLZ
		} else {
			w.blockCompression = true
			w.blockCodec = valuelog.BlockCodecMinLZ
		}
	case compresspolicy.PromotionEmitRaw:
		if forLeaf {
			w.setLeafBlockCompression(false)
			w.leafBlockCodec = valuelog.BlockCodecNone
		} else {
			w.blockCompression = false
			w.blockCodec = valuelog.BlockCodecNone
		}
	case compresspolicy.PromotionKeepCurrent:
		if promo.TargetCodec != valuelog.BlockCodecNone && !compresspolicy.IsZSTDCodec(promo.TargetCodec) {
			if forLeaf {
				w.setLeafBlockCompression(true)
				w.leafBlockCodec = promo.TargetCodec
			} else {
				w.blockCompression = true
				w.blockCodec = promo.TargetCodec
			}
			return
		}
		if promo.SkipReason == compresspolicy.PromotionSkipAlreadyOptimal && compresspolicy.IsZSTDCodec(promo.TargetCodec) {
			level := zstdEncoderLevelFromPolicy(baseDec.ZSTDLevel)
			if forLeaf {
				w.leafBlockZSTDLevel = level
			} else {
				w.blockZSTDLevel = level
			}
		}
	}
}

func leafPageBlockCodecForTier(
	tier compresspolicy.LifecycleTier,
	goal CompressionGoal,
	durability DurabilityMode,
	compressionMode ValueLogCompressionMode,
	autoPolicy ValueLogAutoPolicy,
	configured ValueLogBlockCodec,
	splitLeafLog bool,
	allowOuterLeafZSTD bool,
	disableGenerational bool,
) valuelog.BlockCodec {
	if !splitLeafLog && goal == CompressionGoalAuto {
		return valuelogBlockCodecFromDB(configured)
	}
	intent := compresspolicyIntentFromOptions(
		tier,
		goal,
		durability,
		compressionMode,
		autoPolicy,
		configured,
		allowOuterLeafZSTD,
		disableGenerational,
	)
	intent.Stream = compresspolicy.StreamLeafVLog
	dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return valuelogBlockCodecFromDB(configured)
	}
	return dec.Codec
}

func (db *DB) leafPageBlockCodecForTier(tier compresspolicy.LifecycleTier) valuelog.BlockCodec {
	if db == nil {
		return valuelog.BlockCodecSnappy
	}
	if !db.indexOuterLeavesInValueLog && db.valueLogCompressionGoal == CompressionGoalAuto && db.valueLogBalanceProfile == CompressionBalanceAuto {
		return valuelogBlockCodecFromDB(db.effectiveValueLogBlockCodec())
	}
	intent := db.compressPolicyIntent(tier)
	intent.Stream = compresspolicy.StreamLeafVLog
	dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return valuelogBlockCodecFromDB(db.effectiveValueLogBlockCodec())
	}
	return dec.Codec
}

func leafPageBlockCodecFromOptions(compressionMode ValueLogCompressionMode, autoPolicy ValueLogAutoPolicy, configured ValueLogBlockCodec, splitLeafLog bool) valuelog.BlockCodec {
	return leafPageBlockCodecFromOptionsWithZSTD(compressionMode, autoPolicy, configured, splitLeafLog, true)
}

func leafPageBlockCodecFromOptionsWithZSTD(compressionMode ValueLogCompressionMode, autoPolicy ValueLogAutoPolicy, configured ValueLogBlockCodec, splitLeafLog bool, allowOuterLeafZSTD bool) valuelog.BlockCodec {
	return leafPageBlockCodecForTier(
		compresspolicy.TierGen1WarmRewrite,
		CompressionGoalAuto,
		DurabilityWALOffRelaxed,
		compressionMode,
		autoPolicy,
		configured,
		splitLeafLog,
		allowOuterLeafZSTD,
		false,
	)
}

func scanValueLogSegmentPreferredDictID(seg *valuelog.File) (uint64, error) {
	if seg == nil || seg.File == nil {
		return 0, nil
	}
	const recordFlagGrouped byte = 1 << 0
	info, err := seg.File.Stat()
	if err != nil {
		return 0, err
	}
	size := info.Size()
	if size < int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) {
		return 0, nil
	}
	var (
		recordHeader [valuelog.HeaderSize]byte
		frameHeader  [valuelog.FrameHeaderSize]byte
		off          int64
	)
	for off+int64(valuelog.HeaderSize+valuelog.FrameHeaderSize) <= size {
		if _, err := seg.File.ReadAt(recordHeader[:], off); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// Best-effort scan: tolerate torn tails and stop hint discovery.
				return 0, nil
			}
			return 0, err
		}
		if recordHeader[4] != valuelog.Version {
			// Best-effort scan only understands value-log record layout.
			return 0, nil
		}
		bodyLen := int64(binary.LittleEndian.Uint32(recordHeader[16:20]))
		if off+int64(valuelog.HeaderSize)+bodyLen > size {
			// Best-effort scan: tolerate truncated trailing frame bodies.
			return 0, nil
		}
		// Legacy/non-grouped records do not carry frame headers; skip them.
		if recordHeader[5]&recordFlagGrouped == 0 {
			off += int64(valuelog.HeaderSize) + bodyLen
			continue
		}
		if bodyLen < int64(valuelog.FrameHeaderSize) {
			// Best-effort scan: malformed tail frames should not abort rewrite.
			return 0, nil
		}
		if _, err := seg.File.ReadAt(frameHeader[:], off+int64(valuelog.HeaderSize)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				// Best-effort scan: tolerate torn tails and stop hint discovery.
				return 0, nil
			}
			return 0, err
		}
		if frameHeader[0] != valuelog.FrameVersion {
			off += int64(valuelog.HeaderSize) + bodyLen
			continue
		}
		dictID := binary.LittleEndian.Uint64(frameHeader[4:12])
		if dictID != 0 {
			return dictID, nil
		}
		off += int64(valuelog.HeaderSize) + bodyLen
	}
	return 0, nil
}

func scanValueLogSetPreferredDictID(set *valuelog.Set) (uint64, error) {
	if set == nil || len(set.Files) == 0 {
		return 0, nil
	}
	ids := make([]uint32, 0, len(set.Files))
	for id := range set.Files {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		dictID, err := scanValueLogSegmentPreferredDictID(set.Files[id])
		if err != nil {
			return 0, fmt.Errorf("vlog-rewrite: scan preferred dict segment file=%d: %w", id, err)
		}
		if dictID != 0 {
			return dictID, nil
		}
	}
	return 0, nil
}

func scanValueLogSetPreferredDictIDFiltered(set *valuelog.Set, keep func(uint32, *valuelog.File) bool) (uint64, error) {
	if set == nil || len(set.Files) == 0 {
		return 0, nil
	}
	ids := make([]uint32, 0, len(set.Files))
	for id, seg := range set.Files {
		if keep != nil && !keep(id, seg) {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		dictID, err := scanValueLogSegmentPreferredDictID(set.Files[id])
		if err != nil {
			return 0, fmt.Errorf("vlog-rewrite: scan preferred dict segment file=%d: %w", id, err)
		}
		if dictID != 0 {
			return dictID, nil
		}
	}
	return 0, nil
}

func scanValueLogSetPreferredLeafDictID(set *valuelog.Set) (uint64, error) {
	return scanValueLogSetPreferredDictIDFiltered(set, func(id uint32, _ *valuelog.File) bool {
		lane, _ := valuelog.DecodeFileID(id)
		return lane == rewriteLeafLogLaneID
	})
}

func rewriteLeafDictTrainBytes(cfg compression.TrainConfig) int {
	if cfg.TrainBytes > 0 {
		return cfg.TrainBytes
	}
	return compression.DefaultTrainBytes
}

func rewriteLeafDictMinRecords(cfg compression.TrainConfig) int {
	if cfg.MinRecords > 0 {
		return cfg.MinRecords
	}
	return compression.DefaultTrainMinRecords
}

func rewriteLeafDictBytes(cfg compression.TrainConfig) int {
	if cfg.DictBytes > 0 {
		return cfg.DictBytes
	}
	return compression.DefaultTrainDictBytes
}

var errRewriteLeafDictEnoughSamples = errors.New("vlog-rewrite: enough leaf dict samples")

const (
	dictHoldoutMaxSamples        = 24
	dictHoldoutMaxRawBytes       = 192 << 10
	rewriteValueDictEncoderLevel = zstd.SpeedFastest
	rewriteLeafDictEncoderLevel  = zstd.SpeedDefault
)

func rewriteLeafDictEncoderLevelForZSTD(level zstd.EncoderLevel) zstd.EncoderLevel {
	if level > rewriteLeafDictEncoderLevel {
		return level
	}
	return rewriteLeafDictEncoderLevel
}

func verifyDictAdmissionOnSamples(
	intent compresspolicy.Intent,
	dict []byte,
	samples [][]byte,
	noDictCodec valuelog.BlockCodec,
	noDictZSTDLevel zstd.EncoderLevel,
	dictEncLevel zstd.EncoderLevel,
) compresspolicy.DictAdmissionDecision {
	return verifyDictAdmissionOnSamplesWithOptions(intent, dict, samples, noDictCodec, noDictZSTDLevel, dictEncLevel, false)
}

func verifyObservedDictAdmissionOnSamples(
	intent compresspolicy.Intent,
	dict []byte,
	samples [][]byte,
	noDictCodec valuelog.BlockCodec,
	noDictZSTDLevel zstd.EncoderLevel,
	dictEncLevel zstd.EncoderLevel,
) compresspolicy.DictAdmissionDecision {
	// Legacy GoalAuto callers reuse observed segment dictionaries on >= 32 KiB
	// frames; preserve that compatibility by bypassing only the 16 KiB
	// new-training cutoff when intent.Goal == GoalAuto while still enforcing
	// ratio/margin verification against no-dict block codecs.
	return verifyDictAdmissionOnSamplesWithOptions(intent, dict, samples, noDictCodec, noDictZSTDLevel, dictEncLevel, intent.Goal == compresspolicy.GoalAuto)
}

func verifyDictAdmissionOnSamplesWithOptions(
	intent compresspolicy.Intent,
	dict []byte,
	samples [][]byte,
	noDictCodec valuelog.BlockCodec,
	noDictZSTDLevel zstd.EncoderLevel,
	dictEncLevel zstd.EncoderLevel,
	allowLargeObserved bool,
) compresspolicy.DictAdmissionDecision {
	return verifyDictAdmissionOnSamplesForCohort(intent, dict, samples, noDictCodec, noDictZSTDLevel, dictEncLevel, 0, allowLargeObserved)
}

func verifyDictAdmissionOnSamplesForCohort(
	intent compresspolicy.Intent,
	dict []byte,
	samples [][]byte,
	noDictCodec valuelog.BlockCodec,
	noDictZSTDLevel zstd.EncoderLevel,
	dictEncLevel zstd.EncoderLevel,
	cohortRawBytes int64,
	_ bool,
) compresspolicy.DictAdmissionDecision {
	if !compresspolicy.AllowsDict(intent) {
		return compresspolicy.AdmitDictionary(intent, compresspolicy.DictVerificationObservation{})
	}
	if len(dict) == 0 || len(samples) == 0 {
		return compresspolicy.DictAdmissionDecision{Admit: false, Reason: "insufficient_samples"}
	}
	stride := 1
	if len(samples) > dictHoldoutMaxSamples {
		stride = len(samples) / dictHoldoutMaxSamples
		if stride < 1 {
			stride = 1
		}
	}
	var (
		rawBytes    int64
		sampleCount int
		chosen      [][]byte
	)
	for i := 0; i < len(samples) && len(chosen) < dictHoldoutMaxSamples; i += stride {
		s := samples[i]
		if len(s) == 0 {
			continue
		}
		if len(chosen) > 0 && rawBytes+int64(len(s)) > dictHoldoutMaxRawBytes {
			break
		}
		chosen = append(chosen, s)
		rawBytes += int64(len(s))
		sampleCount++
	}
	if sampleCount == 0 || rawBytes <= 0 {
		return compresspolicy.DictAdmissionDecision{Admit: false, Reason: "insufficient_samples"}
	}
	avgRecordBytes := int(rawBytes / int64(sampleCount))
	if avgRecordBytes > 16<<10 {
		return compresspolicy.AdmitDictionary(intent, compresspolicy.DictVerificationObservation{
			RawBytes:         rawBytes,
			DictBytes:        rawBytes,
			DictStorageBytes: amortizedDictBytesForSample(len(dict), rawBytes, cohortRawBytes),
			AvgRecordBytes:   avgRecordBytes,
			SampleCount:      sampleCount,
		})
	}
	dictLevel := dictEncLevel
	if dictLevel == 0 {
		dictLevel = rewriteValueDictEncoderLevel
	}
	const cowMaxZSTDWindow = 1 << 20
	dictWindow := valuelog.COWZSTDWindowCap(uint64(dictHoldoutMaxRawBytes))
	if dictWindow > cowMaxZSTDWindow {
		dictWindow = cowMaxZSTDWindow
	}
	dictEnc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(dictLevel),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(int(dictWindow)),
		zstd.WithEncoderDict(dict),
	)
	if err != nil {
		return compresspolicy.DictAdmissionDecision{Admit: false, Reason: "invalid_dict"}
	}
	defer dictEnc.Close()

	dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
	groupTargetBytes := dec.TargetFrameBytes
	if groupTargetBytes <= 0 {
		groupTargetBytes = valuelog.NormalizeBlockTargetCompressedBytes(0)
	}
	groupMaxK := dec.MaxFrameK
	if groupMaxK <= 0 {
		groupMaxK = valuelog.MaxFrameK
	}

	var (
		dictBytes       int64
		bestNoDictBytes int64
		dictScratch     []byte
		minlzScratch    []byte
		noDictScratch   []byte
		groupBuf        []byte
		groupCount      int
	)
	evalGroup := func() {
		if len(groupBuf) == 0 {
			return
		}
		rawLen := int64(len(groupBuf))
		encDict := dictEnc.EncodeAll(groupBuf, dictScratch[:0])
		dictScratch = encDict[:0]
		dLen := int64(len(encDict))
		if dLen > rawLen {
			dLen = rawLen
		}
		dictBytes += dLen

		best := rawLen
		if encMinLZ, err := valuelog.EncodeMinLZAuto(minlzScratch[:0], groupBuf); err == nil {
			minlzScratch = encMinLZ[:0]
			if int64(len(encMinLZ)) < best {
				best = int64(len(encMinLZ))
			}
		}
		if noDictCodec != valuelog.BlockCodecNone && noDictCodec != valuelog.BlockCodecMinLZ {
			if encNoDict, err := valuelog.EncodeBlockPayloadForProbe(noDictCodec, noDictZSTDLevel, groupBuf, noDictScratch[:0]); err == nil {
				noDictScratch = encNoDict[:0]
				if int64(len(encNoDict)) < best {
					best = int64(len(encNoDict))
				}
			}
		}
		bestNoDictBytes += best
		groupBuf = groupBuf[:0]
		groupCount = 0
	}
	for _, s := range chosen {
		if groupCount > 0 && (groupCount >= groupMaxK || len(groupBuf)+len(s) > groupTargetBytes) {
			evalGroup()
		}
		groupBuf = append(groupBuf, s...)
		groupCount++
	}
	evalGroup()
	return compresspolicy.AdmitDictionary(intent, compresspolicy.DictVerificationObservation{
		RawBytes:         rawBytes,
		BestNoDictBytes:  bestNoDictBytes,
		DictBytes:        dictBytes,
		DictStorageBytes: amortizedDictBytesForSample(len(dict), rawBytes, cohortRawBytes),
		AvgRecordBytes:   avgRecordBytes,
		SampleCount:      sampleCount,
	})
}

func sampleLiveLeafHoldout(p *pager.Pager, state *DBState, useRawPages bool, maxSamples int) ([][]byte, error) {
	if p == nil || state == nil || state.ValueLogSet == nil || len(state.ValueLogSet.Files) == 0 {
		return nil, nil
	}
	if maxSamples <= 0 {
		maxSamples = dictHoldoutMaxSamples
	}
	maintenanceRoots, err := collectMaintenanceRoots(p, newValueReader(state.ValueLogSet), state)
	if err != nil || len(maintenanceRoots) == 0 {
		return nil, err
	}
	roots := maintenanceRootIDs(maintenanceRoots)
	seen := make(map[page.ValuePtr]struct{}, maxSamples*2)
	samples := make([][]byte, 0, maxSamples)
	totalBytes := int64(0)
	scratch := make([]byte, 0, page.PageSize)
	visit := func(ptr page.LeafLogPtr) error {
		valuePtr := ptr.ValuePtr()
		if _, ok := seen[valuePtr]; ok {
			return nil
		}
		seen[valuePtr] = struct{}{}
		leafPage, usedScratch, err := state.ValueLogSet.ReadUnsafeTo(valuePtr, scratch[:0])
		if err != nil {
			return err
		}
		if usedScratch {
			if cap(leafPage) > rewriteReadScratchMaxCap {
				scratch = nil
			} else {
				scratch = leafPage[:0]
			}
		}
		payload := leafPage
		if !useRawPages {
			var compactErr error
			payload, _, compactErr = valuelog.MaybeCompactLeafLogPayload(leafPage)
			if compactErr != nil {
				return compactErr
			}
		}
		if len(payload) > 0 {
			samples = append(samples, append([]byte(nil), payload...))
			totalBytes += int64(len(payload))
		}
		if len(samples) >= maxSamples || totalBytes >= dictHoldoutMaxRawBytes {
			return errRewriteLeafDictEnoughSamples
		}
		return nil
	}
	if err := leafrefscan.WalkRoots(context.Background(), roots, p.Get, nil, visit); err != nil && !errors.Is(err, errRewriteLeafDictEnoughSamples) {
		return nil, err
	}
	return samples, nil
}

func sampleValueLogFilesPayloadsForDictHoldout(ctx context.Context, files map[uint32]*valuelog.File, ids []uint32, maxSamples int, maxRawBytes int64) ([][]byte, error) {
	if len(files) == 0 || len(ids) == 0 {
		return nil, nil
	}
	if maxSamples <= 0 {
		maxSamples = dictHoldoutMaxSamples
	}
	if maxRawBytes <= 0 {
		maxRawBytes = dictHoldoutMaxRawBytes
	}
	out := make([][]byte, 0, maxSamples)
	var totalBytes int64
	for _, id := range ids {
		if len(out) >= maxSamples || totalBytes >= maxRawBytes {
			break
		}
		f := files[id]
		if f == nil || f.IsRemote() {
			continue
		}
		r := f.ReaderAt()
		size := fileSize(f)
		if r == nil || size <= 0 {
			continue
		}
		remSamples := maxSamples - len(out)
		remBytes := maxRawBytes - totalBytes
		segSamples, err := valuelog.SampleSegmentPayloadsContext(ctx, r, size, remSamples, remBytes)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			continue
		}
		for _, s := range segSamples {
			out = append(out, s)
			totalBytes += int64(len(s))
			if len(out) >= maxSamples || totalBytes >= maxRawBytes {
				break
			}
		}
	}
	return out, nil
}

func trainRewriteLeafDictFromLiveLeafRefs(p *pager.Pager, state *DBState, cfg compression.TrainConfig) ([]byte, error) {
	return trainRewriteLeafDictFromLiveLeafRefsForIntent(p, state, cfg, compresspolicy.Intent{
		Goal: compresspolicy.GoalAuto,
		Tier: compresspolicy.TierGen1WarmRewrite,
	})
}

func valueLogSetLocalBytes(set *valuelog.Set, leafOnly bool) int64 {
	if set == nil {
		return 0
	}
	var total int64
	for id, f := range set.Files {
		if f == nil || f.IsRemote() {
			continue
		}
		if leafOnly {
			laneID, _ := valuelog.DecodeFileID(id)
			if laneID != rewriteLeafLogLaneID {
				continue
			}
		}
		total += fileSize(f)
	}
	return total
}

func trainRewriteLeafDictFromLiveLeafRefsForIntent(p *pager.Pager, state *DBState, cfg compression.TrainConfig, intent compresspolicy.Intent) ([]byte, error) {
	if p == nil || state == nil || state.ValueLogSet == nil {
		return nil, nil
	}
	if !compresspolicy.AllowsDict(intent) {
		return nil, nil
	}
	maintenanceRoots, err := collectMaintenanceRoots(p, newValueReader(state.ValueLogSet), state)
	if err != nil {
		return nil, err
	}
	if len(maintenanceRoots) == 0 {
		return nil, nil
	}
	roots := maintenanceRootIDs(maintenanceRoots)
	targetBytes := rewriteLeafDictTrainBytes(cfg)
	minRecords := rewriteLeafDictMinRecords(cfg)
	if targetBytes <= 0 || minRecords <= 0 {
		return nil, nil
	}
	seen := make(map[page.ValuePtr]struct{}, 1024)
	samples := make([][]byte, 0, minRecords)
	totalBytes := 0
	scratch := make([]byte, 0, page.PageSize)
	visit := func(ptr page.LeafLogPtr) error {
		valuePtr := ptr.ValuePtr()
		if _, ok := seen[valuePtr]; ok {
			return nil
		}
		seen[valuePtr] = struct{}{}
		leafPage, usedScratch, err := state.ValueLogSet.ReadUnsafeTo(valuePtr, scratch[:0])
		if err != nil {
			return err
		}
		if usedScratch {
			if cap(leafPage) > rewriteReadScratchMaxCap {
				scratch = nil
			} else {
				scratch = leafPage[:0]
			}
		}
		payload, _, err := valuelog.MaybeCompactLeafLogPayload(leafPage)
		if err != nil {
			return err
		}
		samples = append(samples, append([]byte(nil), payload...))
		totalBytes += len(payload)
		if totalBytes >= targetBytes && len(samples) >= minRecords {
			return errRewriteLeafDictEnoughSamples
		}
		return nil
	}
	if err := leafrefscan.WalkRoots(context.Background(), roots, p.Get, nil, visit); err != nil && !errors.Is(err, errRewriteLeafDictEnoughSamples) {
		return nil, err
	}
	if len(samples) < minRecords {
		return nil, nil
	}
	// Reserve a bounded out-of-sample holdout slice when enough samples exist
	// so AdmitDictionary evaluates generalization rather than training-set fit.
	trainSamples := samples
	holdoutSamples := samples
	if len(samples) >= 8 {
		holdoutN := len(samples) / 5
		if holdoutN < 4 {
			holdoutN = 4
		}
		if holdoutN > dictHoldoutMaxSamples {
			holdoutN = dictHoldoutMaxSamples
		}
		if len(samples)-holdoutN >= minRecords {
			split := len(samples) - holdoutN
			trainSamples = samples[:split]
			holdoutSamples = samples[split:]
		}
	}
	dict, err := buildRewriteLeafDict(trainSamples, rewriteLeafDictBytes(cfg))
	if err != nil || len(dict) == 0 {
		return nil, nil
	}
	_, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	noDictLevel := zstdEncoderLevelFromPolicy(targetLevel)
	cohortBytes := valueLogSetLocalBytes(state.ValueLogSet, true)
	if cohortBytes <= 0 {
		cohortBytes = valueLogSetLocalBytes(state.ValueLogSet, false)
	}
	adm := verifyDictAdmissionOnSamplesForCohort(intent, dict, holdoutSamples, targetCodec, noDictLevel, rewriteLeafDictEncoderLevelForZSTD(noDictLevel), cohortBytes, false)
	if !adm.Admit {
		return nil, nil
	}
	return dict, nil
}

func buildRewriteLeafDict(samples [][]byte, dictBytes int) ([]byte, error) {
	if len(samples) == 0 || dictBytes <= 0 {
		return nil, nil
	}
	historyCap := compression.DefaultTrainMaxHistoryBytes
	if dictBytes < historyCap {
		historyCap = dictBytes
	}
	history := make([]byte, 0, historyCap)
	for _, sample := range samples {
		if len(history) >= historyCap {
			break
		}
		remain := historyCap - len(history)
		if remain > len(sample) {
			remain = len(sample)
		}
		history = append(history, sample[:remain]...)
	}
	dict, err := tryBuildRewriteLeafDict(samples, history)
	if (err != nil || len(dict) == 0) && len(history) > 0 {
		dict, err = tryBuildRewriteLeafDict(samples, nil)
	}
	if err != nil || len(dict) == 0 {
		return nil, err
	}
	// Never truncate a ZSTD dictionary below its header/content size: slicing
	// off the tail can leave header repeat offsets pointing past content end.
	if len(dict) < dictBytes {
		shaped := make([]byte, dictBytes)
		copy(shaped, dict)
		dict = shaped
	}
	if err := validateRewriteLeafDict(dict); err != nil {
		return nil, err
	}
	return dict, nil
}

func tryBuildRewriteLeafDict(samples [][]byte, history []byte) (dict []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			dict = nil
			err = fmt.Errorf("rewrite leaf dict build panic: %v", r)
		}
	}()
	return zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: samples,
		History:  history,
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
}

func validateRewriteLeafDict(dict []byte) error {
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderDict(dict),
	)
	if err != nil {
		return err
	}
	defer enc.Close()

	dummy := []byte("rewrite_leaf_dict_validation_payload")
	compressed := enc.EncodeAll(dummy, nil)

	dec, err := zstd.NewReader(nil, zstd.WithDecoderDicts(dict))
	if err != nil {
		return err
	}
	defer dec.Close()

	got, err := dec.DecodeAll(compressed, nil)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, dummy) {
		return fmt.Errorf("rewrite leaf dict validation mismatch")
	}
	return nil
}

func resolveRewriteLeafDictUseRawPages(dictLeafPayloadMode func(context.Context, uint64) (bool, bool, error), dictID uint64, fallbackUseRawPages bool) (bool, error) {
	if dictID == 0 || dictLeafPayloadMode == nil {
		return fallbackUseRawPages, nil
	}
	useRawPages, ok, err := dictLeafPayloadMode(context.Background(), dictID)
	if err != nil {
		return false, err
	}
	if ok {
		return useRawPages, nil
	}
	return fallbackUseRawPages, nil
}

func prepareRewriteLeafDict(p *pager.Pager, state *DBState, currentForClass func(context.Context, string) (uint64, error), dictLeafPayloadMode func(context.Context, uint64) (bool, bool, error), dictLookup valuelog.DictLookup, dictPut func(context.Context, []byte) (uint64, error), dictSetCurrentForClass func(context.Context, string, uint64) error, dictSetLeafPayloadMode func(context.Context, uint64, bool) error, cfg compression.TrainConfig) (uint64, []byte, bool, error) {
	return prepareRewriteLeafDictWithAtomicPublish(p, state, currentForClass, dictLeafPayloadMode, dictLookup, dictPut, dictSetCurrentForClass, dictSetLeafPayloadMode, nil, cfg)
}

func prepareRewriteLeafDictWithAtomicPublish(p *pager.Pager, state *DBState, currentForClass func(context.Context, string) (uint64, error), dictLeafPayloadMode func(context.Context, uint64) (bool, bool, error), dictLookup valuelog.DictLookup, dictPut func(context.Context, []byte) (uint64, error), dictSetCurrentForClass func(context.Context, string, uint64) error, dictSetLeafPayloadMode func(context.Context, uint64, bool) error, dictPublishRewriteLeaf func(context.Context, []byte, string, bool) (uint64, error), cfg compression.TrainConfig) (uint64, []byte, bool, error) {
	return prepareRewriteLeafDictWithAtomicPublishForIntent(p, state, compresspolicy.Intent{
		Goal: compresspolicy.GoalAuto,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}, currentForClass, dictLeafPayloadMode, dictLookup, dictPut, dictSetCurrentForClass, dictSetLeafPayloadMode, dictPublishRewriteLeaf, cfg)
}

func prepareRewriteLeafDictWithAtomicPublishForIntent(p *pager.Pager, state *DBState, intent compresspolicy.Intent, currentForClass func(context.Context, string) (uint64, error), dictLeafPayloadMode func(context.Context, uint64) (bool, bool, error), dictLookup valuelog.DictLookup, dictPut func(context.Context, []byte) (uint64, error), dictSetCurrentForClass func(context.Context, string, uint64) error, dictSetLeafPayloadMode func(context.Context, uint64, bool) error, dictPublishRewriteLeaf func(context.Context, []byte, string, bool) (uint64, error), cfg compression.TrainConfig) (uint64, []byte, bool, error) {
	if p == nil || state == nil {
		return 0, nil, false, nil
	}
	if !compresspolicy.AllowsDict(intent) {
		return 0, nil, false, nil
	}
	canLookupDict := dictLookup != nil
	canPublishDict := dictPut != nil
	if !canLookupDict && !canPublishDict {
		return 0, nil, false, nil
	}
	_, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(intent)
	verifyExistingDict := func(dictBytes []byte, useRawPages bool) bool {
		// Only run holdout verification when live leaf pages are present in the
		// database; synthetic unit-test states with empty ValueLogSet preserve
		// pre-registered class-current dictionary lookup behavior.
		holdout, sampleErr := sampleLiveLeafHoldout(p, state, useRawPages, dictHoldoutMaxSamples)
		if sampleErr != nil || len(holdout) == 0 {
			return true
		}
		noDictLevel := zstdEncoderLevelFromPolicy(targetLevel)
		cohortBytes := valueLogSetLocalBytes(state.ValueLogSet, true)
		if cohortBytes <= 0 {
			cohortBytes = valueLogSetLocalBytes(state.ValueLogSet, false)
		}
		adm := verifyDictAdmissionOnSamplesForCohort(intent, dictBytes, holdout, targetCodec, noDictLevel, rewriteLeafDictEncoderLevelForZSTD(noDictLevel), cohortBytes, false)
		return adm.Admit
	}
	if currentForClass != nil && canLookupDict {
		dictID, err := currentForClass(context.Background(), "outer_leaf")
		if err != nil {
			return 0, nil, false, err
		}
		if dictID != 0 {
			dictBytes, err := dictLookup(dictID)
			if err == nil && len(dictBytes) > 0 {
				useRawPages, err := resolveRewriteLeafDictUseRawPages(dictLeafPayloadMode, dictID, false)
				if err != nil {
					return 0, nil, false, err
				}
				if intent.Goal == compresspolicy.GoalAuto || verifyExistingDict(dictBytes, useRawPages) {
					return dictID, dictBytes, useRawPages, nil
				}
				return 0, nil, false, nil
			}
		}
	}
	if canLookupDict {
		if preferredLeafDict, err := scanValueLogSetPreferredLeafDictID(state.ValueLogSet); err != nil {
			return 0, nil, false, err
		} else if preferredLeafDict != 0 {
			dictBytes, err := dictLookup(preferredLeafDict)
			if err == nil && len(dictBytes) > 0 {
				useRawPages, err := resolveRewriteLeafDictUseRawPages(dictLeafPayloadMode, preferredLeafDict, true)
				if err != nil {
					return 0, nil, false, err
				}
				if verifyExistingDict(dictBytes, useRawPages) {
					return preferredLeafDict, dictBytes, useRawPages, nil
				}
			}
		}
		if preferredDictGlobal, err := scanValueLogSetPreferredDictID(state.ValueLogSet); err != nil {
			return 0, nil, false, err
		} else if preferredDictGlobal != 0 {
			dictBytes, err := dictLookup(preferredDictGlobal)
			if err == nil && len(dictBytes) > 0 {
				useRawPages, err := resolveRewriteLeafDictUseRawPages(dictLeafPayloadMode, preferredDictGlobal, true)
				if err != nil {
					return 0, nil, false, err
				}
				if verifyExistingDict(dictBytes, useRawPages) {
					return preferredDictGlobal, dictBytes, useRawPages, nil
				}
			}
		}
	}
	if !canPublishDict {
		return 0, nil, false, nil
	}
	dictBytes, err := trainRewriteLeafDictFromLiveLeafRefsForIntent(p, state, cfg, intent)
	if err != nil || len(dictBytes) == 0 {
		return 0, nil, false, err
	}
	if dictPublishRewriteLeaf != nil {
		dictID, err := dictPublishRewriteLeaf(context.Background(), dictBytes, "outer_leaf", false)
		if err != nil {
			return 0, nil, false, err
		}
		return dictID, dictBytes, false, nil
	}
	dictID, err := dictPut(context.Background(), dictBytes)
	if err != nil {
		return 0, nil, false, err
	}
	if dictSetCurrentForClass != nil {
		if err := dictSetCurrentForClass(context.Background(), "outer_leaf", dictID); err != nil {
			return 0, nil, false, err
		}
	}
	if dictSetLeafPayloadMode != nil {
		if err := dictSetLeafPayloadMode(context.Background(), dictID, false); err != nil {
			return 0, nil, false, err
		}
	}
	return dictID, dictBytes, false, nil
}

// prepareCurrentRewriteLeafDict retains the same state and pager for scans and
// training, including dictionary callbacks that may themselves publish a root.
func (db *DB) prepareCurrentRewriteLeafDict() (id uint64, data []byte, raw bool, retErr error) {
	return db.prepareCurrentRewriteLeafDictForIntent(db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite))
}

func (db *DB) prepareCurrentRewriteLeafDictForIntent(intent compresspolicy.Intent) (id uint64, data []byte, raw bool, retErr error) {
	snap := db.AcquireSnapshot()
	if snap == nil {
		return 0, nil, false, ErrClosed
	}
	defer func() { retErr = errors.Join(retErr, snap.Close()) }()
	db.valueLogStateCaptured("dictionary", snap.state)
	return prepareRewriteLeafDictWithAtomicPublishForIntent(snap.idx.pager, snap.state, intent, db.valueLogDictCurrentForClass, db.valueLogDictLeafPayloadMode, db.valueLogDictLookup, db.valueLogDictPut, db.valueLogDictSetCurrentForClass, db.valueLogDictSetLeafPayloadMode, db.valueLogDictPublishRewriteLeaf, compression.TrainConfig{})
}

func hasRewriteSourceSelection(opts ValueLogRewriteOnlineOptions) bool {
	if len(opts.SourceFileIDs) > 0 {
		return true
	}
	if opts.MaxSourceSegments > 0 {
		return true
	}
	if opts.MaxSourceBytes > 0 {
		return true
	}
	if opts.MinSegmentStaleRatio > 0 {
		return true
	}
	if opts.MinSegmentStaleBytes > 0 {
		return true
	}
	if opts.MinSegmentAge > 0 {
		return true
	}
	if opts.CodecUpgradeToZSTD {
		return true
	}
	if (opts.AllowSmallRewriteLaneCoalesce && !opts.disableSmallRewriteLaneCoalesce) || opts.AllowSmallPrimarySegmentConsolidation || opts.consolidateSmallPrimarySegmentsMaxBytes > 0 {
		return true
	}
	return false
}

func hasOnlyExplicitRewriteSources(opts ValueLogRewriteOnlineOptions) bool {
	return len(opts.SourceFileIDs) > 0 &&
		opts.MaxSourceSegments <= 0 &&
		opts.MaxSourceBytes <= 0 &&
		opts.MinSegmentStaleRatio <= 0 &&
		opts.MinSegmentStaleBytes <= 0 &&
		opts.MinSegmentAge <= 0
}

func selectExplicitRewriteSourceIDs(sourceFileIDs []uint32, files map[uint32]*valuelog.File) map[uint32]struct{} {
	if len(sourceFileIDs) == 0 || len(files) == 0 {
		return nil
	}
	selected := make(map[uint32]struct{}, len(sourceFileIDs))
	for _, id := range sourceFileIDs {
		if _, ok := files[id]; !ok {
			continue
		}
		selected[id] = struct{}{}
	}
	if len(selected) == 0 {
		return nil
	}
	return selected
}

func selectSingleExplicitRewriteSourceID(sourceFileIDs []uint32, files map[uint32]*valuelog.File) (uint32, bool) {
	if len(sourceFileIDs) != 1 || len(files) == 0 {
		return 0, false
	}
	id := sourceFileIDs[0]
	if _, ok := files[id]; !ok {
		return 0, false
	}
	return id, true
}

func (db *DB) isLeafLogValueFileID(fileID uint32) bool {
	lane, _ := valuelog.DecodeFileID(fileID)
	return lane == rewriteLeafLogLaneID
}

func (db *DB) isLeafLogValueFile(id uint32, f *valuelog.File) bool {
	// Per-root value-log leaf storage can be wired by the command-WAL inline
	// appender even when the DB-level default keeps outer leaves in pager pages.
	// Ordinary value-log maintenance must still exclude those leaf_vlog files.
	if f != nil && f.Path != "" && db != nil && db.dir != "" {
		dir := filepath.Clean(filepath.Dir(f.Path))
		if dir == filepath.Clean(LeafLogDirPath(db.dir)) {
			return true
		}
		if dir == filepath.Clean(ValueLogDirPath(db.dir)) {
			return false
		}
	}
	if db == nil {
		return false
	}
	if db.leafPageLog == nil && !db.indexOuterLeavesInValueLog {
		db.mu.RLock()
		hasManifest := db.leafGenerationManifest != nil
		db.mu.RUnlock()
		if !hasManifest {
			return false
		}
	}
	return db.isLeafLogValueFileID(id)
}

func (db *DB) valueOnlyValueLogFiles(files map[uint32]*valuelog.File) map[uint32]*valuelog.File {
	if len(files) == 0 {
		return nil
	}
	filtered := make(map[uint32]*valuelog.File, len(files))
	for id, f := range files {
		if f == nil {
			continue
		}
		if db.isLeafLogValueFile(id, f) {
			continue
		}
		filtered[id] = f
	}
	return filtered
}

func rewritePlanNeedsLiveEstimate(opts ValueLogRewriteOnlineOptions) bool {
	if !hasRewriteSourceSelection(opts) {
		return false
	}
	if len(opts.SourceFileIDs) == 0 {
		return opts.MinSegmentStaleRatio > 0 || opts.MinSegmentStaleBytes > 0 || opts.MaxSourceSegments > 0 || opts.MaxSourceBytes > 0 || opts.CodecUpgradeToZSTD || (opts.AllowSmallRewriteLaneCoalesce && !opts.disableSmallRewriteLaneCoalesce) || opts.AllowSmallPrimarySegmentConsolidation || opts.consolidateSmallPrimarySegmentsMaxBytes > 0
	}
	return opts.MinSegmentStaleRatio > 0 || opts.MinSegmentStaleBytes > 0
}

func normalizeStaleRatio(v float64) float64 {
	if v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

// ValueLogRewritePlan returns the segments that would be selected for sparse
// online rewrite given opts. It performs the same live-byte estimation work as
// ValueLogRewriteOnline sparse selection, but does not modify the DB.
func (db *DB) ValueLogRewritePlan(ctx context.Context, opts ValueLogRewriteOnlineOptions) (ValueLogRewritePlan, error) {
	var plan ValueLogRewritePlan
	if db == nil {
		return plan, fmt.Errorf("missing db")
	}
	if db.valueLogManager == nil {
		return plan, fmt.Errorf("value log manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := db.publishValueLogSetNoRefresh(); err != nil {
		return plan, err
	}

	// Prefer no-refresh snapshots to avoid repeated filesystem scans on the hot
	// path. Fall back to a refresh if the manager has not yet discovered any
	// segments (or if another process created segments on disk).
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil || len(set.Files) == 0 {
		if set != nil {
			_ = db.valueLogManager.Release(set)
		}
		if err := db.valueLogManager.Refresh(); err != nil {
			return plan, err
		}
		set = db.valueLogManager.CurrentSetNoRefresh()
	}
	if set != nil {
		defer func() { _ = db.valueLogManager.Release(set) }()
	}
	files := db.valueOnlyValueLogFiles(set.Files)
	if !opts.AllowRemoteRehydration {
		localFiles, remoteSegs, remoteBytes := splitLocalAndRemoteValueLogFiles(files)
		plan.RemoteImmutableSkippedSegments = remoteSegs
		plan.RemoteImmutableSkippedBytes = remoteBytes
		files = localFiles
	}
	if len(files) == 0 {
		return plan, nil
	}

	plan.SegmentsTotal = len(files)
	knownSizes := make(map[uint32]int64, len(files))
	for id, f := range files {
		sz := fileSize(f)
		if sz > 0 {
			knownSizes[id] = sz
			plan.BytesTotal += sz
		}
	}

	var liveByID map[uint32]int64
	var liveCopyByID map[uint32]int64
	var err error
	// Without selection knobs, the plan is just the global totals and should not
	// scan the tree to estimate live bytes. Explicit SourceFileIDs normally also
	// skip estimation, except when callers provide stale-byte/ratio filters and
	// need current live-byte economics for those exact IDs.
	if rewritePlanNeedsLiveEstimate(opts) {
		liveByID, liveCopyByID, err = db.estimateValueLogLiveAndCopyBytesBySegmentWithProtected(
			ctx,
			db.valueLogRewriteLeafGenerationProtectedRootIDs(opts),
			db.valueLogRewriteLeafGenerationProtectedSystemRootIDs(opts),
		)
		if err != nil {
			return plan, err
		}
	}

	sourceIDs := map[uint32]struct{}(nil)
	var selectionStats rewriteSourceSelectionStats
	if hasOnlyExplicitRewriteSources(opts) {
		sourceIDs = selectExplicitRewriteSourceIDs(opts.SourceFileIDs, files)
	} else if hasRewriteSourceSelection(opts) {
		active := currentValueLogIDs(&valuelog.Set{Files: files})
		if opts.promotionIntent == nil {
			intent := db.compressPolicyIntent(effectiveRewriteTier(opts.compressionTier))
			opts.promotionIntent = &intent
		}
		opts.reservedRewriteLanes = db.valueLogManager.ReservedRewriteLanes()
		opts.coalesceWritableFileIDs = db.currentWritableFileIDSet()
		opts.coalesceTargetSegmentBytes = db.effectiveValueLogRewriteMaxSegmentBytes(opts)
		opts.coalesceSkipGroups, opts.coalesceSaturated = db.snapshotRewriteCoalesceSkipState()
		opts.coalesceCopyBytesByID = liveCopyByID
		sourceIDs, selectionStats, err = selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx, opts, files, active, liveByID, db.valueLogRewriteTargetCodecIsZSTDForTier(opts.compressionTier), knownSizes)
		if err != nil {
			return plan, err
		}
	}
	plan.AgeBlockedSegments = selectionStats.ageBlockedSegments
	plan.AgeBlockedBytesTotal = selectionStats.ageBlockedBytesTotal
	plan.AgeBlockedBytesLive = selectionStats.ageBlockedBytesLive
	plan.AgeBlockedBytesStale = selectionStats.ageBlockedBytesStale
	plan.AgeBlockedMinRemainingAge = selectionStats.ageBlockedMinRemainingAge
	plan.CodecUpgradeSkippedPareto = selectionStats.codecUpgradeSkippedPareto
	plan.CodecUpgradeSkippedIncompressible = selectionStats.codecUpgradeSkippedIncompressible

	// Populate live/stale totals when we have a live-byte estimate.
	if liveByID != nil {
		for id := range files {
			size := knownSizes[id]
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

	if len(sourceIDs) > 0 {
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
			size := knownSizes[id]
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
	}

	return plan, nil
}

// rewrite-plan tests need to count uncached live-byte estimation passes without
// serializing the entire package. Keep the hook registry unexported and make
// registration/removal cheap so tests can install independent counters.
var rewritePlanLiveEstimateHook struct {
	mu sync.Mutex
	fn func()
}

func registerRewritePlanLiveEstimateHook(hook func()) func() {
	rewritePlanLiveEstimateHook.mu.Lock()
	prev := rewritePlanLiveEstimateHook.fn
	rewritePlanLiveEstimateHook.fn = hook
	rewritePlanLiveEstimateHook.mu.Unlock()
	return func() {
		rewritePlanLiveEstimateHook.mu.Lock()
		rewritePlanLiveEstimateHook.fn = prev
		rewritePlanLiveEstimateHook.mu.Unlock()
	}
}

func runRewritePlanLiveEstimateHook() {
	rewritePlanLiveEstimateHook.mu.Lock()
	hook := rewritePlanLiveEstimateHook.fn
	rewritePlanLiveEstimateHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func rewritePlanLiveBytesKeyForState(state *DBState) (valueLogRewriteLiveBytesKey, bool) {
	if state == nil {
		return valueLogRewriteLiveBytesKey{}, false
	}
	return valueLogRewriteLiveBytesKey{
		commitSeq:  state.CommitSeq,
		rootID:     state.RootPageID,
		systemRoot: state.SystemRootPageID,
	}, true
}

func (db *DB) loadCachedValueLogLiveBytes(key valueLogRewriteLiveBytesKey) (map[uint32]int64, bool) {
	if db == nil {
		return nil, false
	}
	db.rewritePlanLiveBytesMu.RLock()
	if db.rewritePlanLiveBytesCache.key != key || db.rewritePlanLiveBytesCache.liveByID == nil {
		db.rewritePlanLiveBytesMu.RUnlock()
		return nil, false
	}
	// The cached live-byte map is published by clone-and-replace and never mutated
	// in place after publication, so internal callers can share the immutable map
	// directly without cloning on every cache hit.
	liveByID := db.rewritePlanLiveBytesCache.liveByID
	db.rewritePlanLiveBytesMu.RUnlock()
	return liveByID, true
}

func cloneValueLogLiveBytesMap(src map[uint32]int64) map[uint32]int64 {
	if len(src) == 0 {
		return map[uint32]int64{}
	}
	dst := make(map[uint32]int64, len(src))
	for id, live := range src {
		dst[id] = live
	}
	return dst
}

func cloneValueLogReferencedSegmentsByRoot(src map[uint64]map[uint32]struct{}) map[uint64]map[uint32]struct{} {
	if src == nil {
		return nil
	}
	dst := make(map[uint64]map[uint32]struct{}, len(src))
	for rootID, segs := range src {
		if len(segs) == 0 {
			dst[rootID] = nil
			continue
		}
		clonedSegs := make(map[uint32]struct{}, len(segs))
		for id := range segs {
			clonedSegs[id] = struct{}{}
		}
		dst[rootID] = clonedSegs
	}
	return dst
}

func cloneRootUsesAllOuterLeafRefs(src map[uint64]bool) map[uint64]bool {
	if src == nil {
		return nil
	}
	dst := make(map[uint64]bool, len(src))
	for rootID, uses := range src {
		dst[rootID] = uses
	}
	return dst
}

func (db *DB) loadCachedValueLogReferencedSegmentsByRoot(key valueLogRewriteLiveBytesKey) (map[uint64]map[uint32]struct{}, bool) {
	segmentsByRoot, _, ok := db.loadCachedValueLogRewriteRootHints(key)
	return segmentsByRoot, ok
}

func (db *DB) loadCachedValueLogRewriteRootHints(key valueLogRewriteLiveBytesKey) (map[uint64]map[uint32]struct{}, map[uint64]bool, bool) {
	if db == nil {
		return nil, nil, false
	}
	db.rewritePlanLiveBytesMu.RLock()
	if db.rewritePlanLiveBytesCache.key != key || db.rewritePlanLiveBytesCache.segmentsByRoot == nil {
		db.rewritePlanLiveBytesMu.RUnlock()
		return nil, nil, false
	}
	segmentsByRoot := db.rewritePlanLiveBytesCache.segmentsByRoot
	rootUsesAllOuterLeafRefs := db.rewritePlanLiveBytesCache.rootUsesAllOuterLeafRefs
	db.rewritePlanLiveBytesMu.RUnlock()
	return segmentsByRoot, rootUsesAllOuterLeafRefs, true
}

func (db *DB) loadCachedValueLogLiveAndCopyBytes(key valueLogRewriteLiveBytesKey) (map[uint32]int64, map[uint32]int64, bool) {
	if db == nil {
		return nil, nil, false
	}
	db.rewritePlanLiveBytesMu.RLock()
	if db.rewritePlanLiveBytesCache.key != key || db.rewritePlanLiveBytesCache.liveByID == nil {
		db.rewritePlanLiveBytesMu.RUnlock()
		return nil, nil, false
	}
	liveByID := db.rewritePlanLiveBytesCache.liveByID
	liveCopyByID := db.rewritePlanLiveBytesCache.liveCopyByID
	db.rewritePlanLiveBytesMu.RUnlock()
	return liveByID, liveCopyByID, true
}

func (db *DB) storeCachedValueLogLiveAndCopyBytes(key valueLogRewriteLiveBytesKey, liveByID, liveCopyByID map[uint32]int64, segmentsByRoot map[uint64]map[uint32]struct{}, rootUsesAllOuterLeafRefs map[uint64]bool) {
	if db == nil {
		return
	}
	cloned := cloneValueLogLiveBytesMap(liveByID)
	var clonedCopy map[uint32]int64
	if liveCopyByID != nil {
		clonedCopy = cloneValueLogLiveBytesMap(liveCopyByID)
	}
	clonedRoots := cloneValueLogReferencedSegmentsByRoot(segmentsByRoot)
	clonedLeafLog := cloneRootUsesAllOuterLeafRefs(rootUsesAllOuterLeafRefs)
	db.rewritePlanLiveBytesMu.Lock()
	db.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{
		key:                      key,
		liveByID:                 cloned,
		liveCopyByID:             clonedCopy,
		segmentsByRoot:           clonedRoots,
		rootUsesAllOuterLeafRefs: clonedLeafLog,
	}
	db.rewritePlanLiveBytesMu.Unlock()
}

func (db *DB) storeCachedValueLogLiveBytes(key valueLogRewriteLiveBytesKey, liveByID map[uint32]int64, segmentsByRoot map[uint64]map[uint32]struct{}, rootUsesAllOuterLeafRefs map[uint64]bool) {
	db.storeCachedValueLogLiveAndCopyBytes(key, liveByID, nil, segmentsByRoot, rootUsesAllOuterLeafRefs)
}

func rootReferencesRewriteTarget(rootSegs map[uint32]struct{}, restrictSource, restrictSingleID bool, singleSourceID uint32, sourceIDs map[uint32]struct{}) bool {
	if len(rootSegs) == 0 {
		return false
	}
	if !restrictSource {
		return true
	}
	if restrictSingleID {
		_, ok := rootSegs[singleSourceID]
		return ok
	}
	if len(rootSegs) <= len(sourceIDs) {
		for id := range rootSegs {
			if _, ok := sourceIDs[id]; ok {
				return true
			}
		}
		return false
	}
	for id := range sourceIDs {
		if _, ok := rootSegs[id]; ok {
			return true
		}
	}
	return false
}

var valueLogRewriteScanRootHook struct {
	mu sync.Mutex
	fn func(rootID uint64)
}

var valueLogRewriteDeferredBatchHook struct {
	mu sync.Mutex
	fn func(batchIndex int)
}

var valueLogRewriteBeforeStaleOnlyRetryHook struct {
	mu sync.Mutex
	fn func()
}

func registerValueLogRewriteBeforeStaleOnlyRetryHook(hook func()) func() {
	valueLogRewriteBeforeStaleOnlyRetryHook.mu.Lock()
	prev := valueLogRewriteBeforeStaleOnlyRetryHook.fn
	valueLogRewriteBeforeStaleOnlyRetryHook.fn = hook
	valueLogRewriteBeforeStaleOnlyRetryHook.mu.Unlock()
	return func() {
		valueLogRewriteBeforeStaleOnlyRetryHook.mu.Lock()
		valueLogRewriteBeforeStaleOnlyRetryHook.fn = prev
		valueLogRewriteBeforeStaleOnlyRetryHook.mu.Unlock()
	}
}

func runValueLogRewriteBeforeStaleOnlyRetryHook() {
	valueLogRewriteBeforeStaleOnlyRetryHook.mu.Lock()
	fn := valueLogRewriteBeforeStaleOnlyRetryHook.fn
	valueLogRewriteBeforeStaleOnlyRetryHook.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func registerValueLogRewriteDeferredBatchHook(hook func(batchIndex int)) func() {
	valueLogRewriteDeferredBatchHook.mu.Lock()
	prev := valueLogRewriteDeferredBatchHook.fn
	valueLogRewriteDeferredBatchHook.fn = hook
	valueLogRewriteDeferredBatchHook.mu.Unlock()
	return func() {
		valueLogRewriteDeferredBatchHook.mu.Lock()
		valueLogRewriteDeferredBatchHook.fn = prev
		valueLogRewriteDeferredBatchHook.mu.Unlock()
	}
}

func runValueLogRewriteDeferredBatchHook(batchIndex int) {
	valueLogRewriteDeferredBatchHook.mu.Lock()
	hook := valueLogRewriteDeferredBatchHook.fn
	valueLogRewriteDeferredBatchHook.mu.Unlock()
	if hook != nil {
		hook(batchIndex)
	}
}

const (
	defaultMaxDeferredRewriteSwapCount       = 65536
	defaultMaxDeferredRewriteSwapBytes int64 = 16 << 20
	deferredRewriteSwapStructSize      int64 = 64
)

var (
	deferredRewriteSwapMaxCount     = defaultMaxDeferredRewriteSwapCount
	deferredRewriteSwapMaxBytes     = defaultMaxDeferredRewriteSwapBytes
	removeUnpublishedRewriteSegment = os.Remove
	// ErrDeferredRewriteSwapCapExceeded is returned when a deferred
	// segment-reduction rewrite exceeds the in-memory swap buffer cap.
	ErrDeferredRewriteSwapCapExceeded = errors.New("value-log rewrite: deferred coalescing swap buffer exceeded cap")
)

func registerValueLogRewriteScanRootHook(hook func(rootID uint64)) func() {
	valueLogRewriteScanRootHook.mu.Lock()
	prev := valueLogRewriteScanRootHook.fn
	valueLogRewriteScanRootHook.fn = hook
	valueLogRewriteScanRootHook.mu.Unlock()
	return func() {
		valueLogRewriteScanRootHook.mu.Lock()
		valueLogRewriteScanRootHook.fn = prev
		valueLogRewriteScanRootHook.mu.Unlock()
	}
}

func runValueLogRewriteScanRootHook(rootID uint64) {
	valueLogRewriteScanRootHook.mu.Lock()
	hook := valueLogRewriteScanRootHook.fn
	valueLogRewriteScanRootHook.mu.Unlock()
	if hook != nil {
		hook(rootID)
	}
}

var valueLogRewriteInspectRootStorageHook struct {
	mu sync.Mutex
	fn func(rootID uint64)
}

func registerValueLogRewriteInspectRootStorageHook(hook func(rootID uint64)) func() {
	valueLogRewriteInspectRootStorageHook.mu.Lock()
	prev := valueLogRewriteInspectRootStorageHook.fn
	valueLogRewriteInspectRootStorageHook.fn = hook
	valueLogRewriteInspectRootStorageHook.mu.Unlock()
	return func() {
		valueLogRewriteInspectRootStorageHook.mu.Lock()
		valueLogRewriteInspectRootStorageHook.fn = prev
		valueLogRewriteInspectRootStorageHook.mu.Unlock()
	}
}

func runValueLogRewriteInspectRootStorageHook(rootID uint64) {
	valueLogRewriteInspectRootStorageHook.mu.Lock()
	hook := valueLogRewriteInspectRootStorageHook.fn
	valueLogRewriteInspectRootStorageHook.mu.Unlock()
	if hook != nil {
		hook(rootID)
	}
}

func closeRewriteSnapshot(errp *error, snap *Snapshot) {
	if snap == nil {
		return
	}
	if closeErr := snap.Close(); closeErr != nil {
		if errp != nil && *errp != nil {
			*errp = errors.Join(*errp, closeErr)
			return
		}
		if errp != nil {
			*errp = closeErr
		}
	}
}

func (db *DB) estimateValueLogLiveBytesBySegment(ctx context.Context) (map[uint32]int64, error) {
	liveByID, _, err := db.estimateValueLogLiveAndCopyBytesBySegment(ctx)
	return liveByID, err
}

func (db *DB) estimateValueLogLiveAndCopyBytesBySegment(ctx context.Context) (_ map[uint32]int64, _ map[uint32]int64, err error) {
	if db == nil {
		return nil, nil, fmt.Errorf("missing db")
	}
	return db.estimateValueLogLiveAndCopyBytesBySegmentWithProtected(
		ctx,
		db.protectedLeafGenerationRootIDsFromLeafPageLog(),
		db.protectedLeafGenerationSystemRootIDsFromLeafPageLog(),
	)
}

func (db *DB) estimateValueLogLiveAndCopyBytesBySegmentWithProtected(
	ctx context.Context,
	protectedRootIDs, protectedSystemRootIDs []uint64,
) (_ map[uint32]int64, _ map[uint32]int64, err error) {
	tryWarmSnapshotOrLedger := func(snap *Snapshot) (map[uint32]int64, map[uint32]int64, bool, bool) {
		cacheKey, cacheable := rewritePlanLiveBytesKeyForState(snap.state)
		if cacheable {
			if liveByID, liveCopyByID, ok := db.loadCachedValueLogLiveAndCopyBytes(cacheKey); ok && liveCopyByID != nil {
				return liveByID, liveCopyByID, true, false
			}
		}
		if !db.indexOuterLeavesInValueLog {
			return nil, nil, false, false
		}
		extraRoots, extraSystemRoots := filterExtraProtectedRootsForSnapshot(snap, protectedRootIDs, protectedSystemRootIDs)
		if len(extraRoots) > 0 || len(extraSystemRoots) > 0 {
			return nil, nil, false, false
		}
		if !db.hasOrdinaryValueLogSegments(snap.state.ValueLogSet) {
			emptyLive := map[uint32]int64{}
			emptyCopy := map[uint32]int64{}
			if cacheable {
				var segsByRoot map[uint64]map[uint32]struct{}
				var rootLeaf map[uint64]bool
				if cachedSegs, cachedLeaf, ok := db.loadCachedValueLogRewriteRootHints(cacheKey); ok {
					segsByRoot, rootLeaf = cachedSegs, cachedLeaf
				} else if snap.state.SystemRootPageID == 0 {
					segsByRoot = map[uint64]map[uint32]struct{}{}
				}
				db.storeCachedValueLogLiveAndCopyBytes(cacheKey, emptyLive, emptyCopy, segsByRoot, rootLeaf)
			}
			return emptyLive, emptyCopy, true, true
		}
		vlogLedger := db.valueLogSegmentLedger()
		if vlogLedger == nil {
			return nil, nil, false, true
		}
		basis, basisOK := captureValueLogSegmentLedgerBasis(snap)
		if !basisOK {
			return nil, nil, false, true
		}
		refs, liveByID, liveCopyByID, ok := vlogLedger.lookupPlanTotals(db, basis, snap.state.ValueLogSet)
		if !ok {
			return nil, nil, false, true
		}
		if cacheable {
			var segsByRoot map[uint64]map[uint32]struct{}
			var rootLeaf map[uint64]bool
			if cachedSegs, cachedLeaf, ok := db.loadCachedValueLogRewriteRootHints(cacheKey); ok {
				segsByRoot, rootLeaf = cachedSegs, cachedLeaf
			} else if snap.state.SystemRootPageID == 0 {
				if snap.state.RootPageID != 0 {
					segsByRoot = map[uint64]map[uint32]struct{}{snap.state.RootPageID: refs}
				} else {
					segsByRoot = map[uint64]map[uint32]struct{}{}
				}
			}
			db.storeCachedValueLogLiveAndCopyBytes(cacheKey, liveByID, liveCopyByID, segsByRoot, rootLeaf)
		}
		return liveByID, liveCopyByID, true, true
	}

	estimate := func() (_ map[uint32]int64, _ map[uint32]int64, err error) {
		if ctx == nil {
			ctx = context.Background()
		}

		snap := db.AcquireSnapshot()
		if snap == nil || snap.state == nil || snap.idx == nil {
			closeRewriteSnapshot(&err, snap)
			return nil, nil, fmt.Errorf("missing snapshot state")
		}
		if liveByID, liveCopyByID, hit, canUseLedger := tryWarmSnapshotOrLedger(snap); hit {
			closeRewriteSnapshot(&err, snap)
			return liveByID, liveCopyByID, err
		} else if canUseLedger {
			if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
				vlogLedger.mu.RLock()
				maybeInFlightCommit := vlogLedger.valid && vlogLedger.liveBytesValid
				vlogLedger.mu.RUnlock()
				if maybeInFlightCommit {
					// Synchronize briefly with durablePublishMu in case snap observed
					// a commit mid-post-activation or raced a newer publication, then
					// retry the warm O(segments) ledger lookup once before scanning.
					closeRewriteSnapshot(&err, snap)
					snap = nil
					if db.lockDurablePublishContextDeferOnPrivateBuild(ctx) {
						db.durablePublishMu.Unlock()
					}
					snap = db.AcquireSnapshot()
					if snap == nil || snap.state == nil || snap.idx == nil {
						closeRewriteSnapshot(&err, snap)
						return nil, nil, fmt.Errorf("missing snapshot state")
					}
					if liveByID2, liveCopyByID2, hit2, _ := tryWarmSnapshotOrLedger(snap); hit2 {
						closeRewriteSnapshot(&err, snap)
						return liveByID2, liveCopyByID2, err
					}
				}
			}
		}

		var vlogSeedScan *valueLogSeedScanHandle
		releaseSeedScan := func() {
			if vlogSeedScan != nil {
				vlogSeedScan.release()
				vlogSeedScan = nil
			}
		}
		defer releaseSeedScan()

		extraRoots, extraSystemRoots := filterExtraProtectedRootsForSnapshot(snap, protectedRootIDs, protectedSystemRootIDs)
		seedEligible := db.indexOuterLeavesInValueLog && len(extraRoots) == 0 && len(extraSystemRoots) == 0
		if seedEligible {
			if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
				// Arm seed-scan catchup tracking BEFORE acquiring the scan snapshot
				// so every concurrent commit after snap's CommitSeq is captured in
				// vlogLedger.catchup without gaps.
				vlogSeedScan = vlogLedger.beginSeedScanTracker()
				closeRewriteSnapshot(&err, snap)
				snap = db.AcquireSnapshot()
				if snap == nil || snap.state == nil || snap.idx == nil {
					closeRewriteSnapshot(&err, snap)
					return nil, nil, fmt.Errorf("missing snapshot state")
				}
				if liveByID, liveCopyByID, hit, _ := tryWarmSnapshotOrLedger(snap); hit {
					closeRewriteSnapshot(&err, snap)
					return liveByID, liveCopyByID, err
				}
				extraRoots, extraSystemRoots = filterExtraProtectedRootsForSnapshot(snap, protectedRootIDs, protectedSystemRootIDs)
				seedEligible = len(extraRoots) == 0 && len(extraSystemRoots) == 0
				if seedEligible && vlogSeedScan != nil {
					vlogSeedScan.pinBasis(snap.idx.id, snap.state.CommitSeq)
				} else {
					releaseSeedScan()
				}
			}
		}
		defer closeRewriteSnapshot(&err, snap)

		cacheKey, cacheable := rewritePlanLiveBytesKeyForState(snap.state)
		scanOpts := maintenanceReachabilityScanOptions{
			Collectors: maintenanceReachabilityValueLogLiveBytes,
		}
		if seedEligible {
			scanOpts.Collectors |= maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogSegments
			scanOpts.CollectGroupedFrameCounts = true
		}
		runRewritePlanLiveEstimateHook()
		result, err := db.maintenanceReachabilityScan(ctx, snap, scanOpts)
		if err != nil {
			return nil, nil, err
		}
		liveByID := result.valueLogLiveBytesBySegment
		liveCopyByID := result.valueLogLiveCopyBytesBySegment
		if cacheable {
			db.storeCachedValueLogLiveAndCopyBytes(cacheKey, liveByID, liveCopyByID, result.valueLogReferencedSegmentsByRoot, result.rootUsesAllOuterLeafRefs)
		}
		if seedEligible {
			if vlogLedger := db.valueLogSegmentLedger(); vlogLedger != nil {
				if seedBasis, basisOK := captureValueLogSegmentLedgerBasis(snap); basisOK {
					totals := make(map[uint32]valueLogSegmentTotals, len(result.valueLogRefCounts))
					var nonOrdinaryRefs map[uint32]uint64
					for fileID, cnt := range result.valueLogRefCounts {
						if fileID == 0 || cnt == 0 {
							continue
						}
						if !isOrdinaryValueLogFileID(fileID) {
							if nonOrdinaryRefs == nil {
								nonOrdinaryRefs = make(map[uint32]uint64, 2)
							}
							nonOrdinaryRefs[fileID] = cnt
							continue
						}
						totals[fileID] = valueLogSegmentTotals{
							liveRefs:         cnt,
							liveBytes:        liveByID[fileID],
							liveRecords:      result.valueLogLiveRecordsBySegment[fileID],
							maxGroupedOffset: result.valueLogMaxGroupedOffsetBySegment[fileID],
							hasGrouped:       result.valueLogHasGroupedBySegment[fileID],
						}
					}
					seed := valueLogSegmentLedgerSeed{
						totals:                 totals,
						liveBytesValid:         true,
						groupedFrames:          result.valueLogGroupedFrames,
						groupedFramesValid:     result.valueLogGroupedFramesComplete,
						nonOrdinaryRefs:        nonOrdinaryRefs,
						nonOrdinaryRefsTracked: true,
					}
					if db.lockDurablePublishContextDeferOnPrivateBuild(ctx) {
						seeded := false
						view := db.snapshotViewRO.Load()
						if view != nil && view.state != nil && view.idx != nil {
							seeded = vlogLedger.seedAndCatchUpWithDetails(
								seedBasis,
								seed,
								0,
								nil,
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
			}
		}
		releaseSeedScan()
		return liveByID, liveCopyByID, nil
	}

	liveByID, liveCopyByID, err := estimate()
	if err != nil && errors.Is(err, valuelog.ErrFileNotFound) {
		// Refresh/re-publish value-log set once when live-byte estimation races
		// segment registration (for example, new outer-leaf segments).
		if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
			return nil, nil, refreshErr
		}
		return estimate()
	}
	return liveByID, liveCopyByID, err
}

type groupedRecordKey struct {
	fileID uint32
	start  uint64
}

func valueLogRecordLengthNeedsHeader(ptr page.ValuePtr, hint uint32) bool {
	return hint == 0
}

var valueLogRecordLengthHeaderReadHook struct {
	mu sync.Mutex
	fn func()
}

func registerValueLogRecordLengthHeaderReadHook(hook func()) func() {
	valueLogRecordLengthHeaderReadHook.mu.Lock()
	prev := valueLogRecordLengthHeaderReadHook.fn
	valueLogRecordLengthHeaderReadHook.fn = hook
	valueLogRecordLengthHeaderReadHook.mu.Unlock()
	return func() {
		valueLogRecordLengthHeaderReadHook.mu.Lock()
		valueLogRecordLengthHeaderReadHook.fn = prev
		valueLogRecordLengthHeaderReadHook.mu.Unlock()
	}
}

func runValueLogRecordLengthHeaderReadHook() {
	valueLogRecordLengthHeaderReadHook.mu.Lock()
	hook := valueLogRecordLengthHeaderReadHook.fn
	valueLogRecordLengthHeaderReadHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func readValueLogRecordLengthFromHeader(r io.ReaderAt, start int64) (uint32, error) {
	runValueLogRecordLengthHeaderReadHook()
	var header [valuelog.HeaderSize]byte
	if _, err := r.ReadAt(header[:], start); err != nil {
		return 0, err
	}
	if header[4] != valuelog.Version {
		return 0, valuelog.ErrCorrupt
	}
	valueLen := uint32(header[16]) | uint32(header[17])<<8 | uint32(header[18])<<16 | uint32(header[19])<<24
	return uint32(valuelog.HeaderSize-4) + valueLen, nil
}

func (db *DB) valueLogRecordLengthForRewrite(ptr page.ValuePtr) (uint32, error) {
	return db.valueLogRecordLengthForRewriteInSet(ptr, nil)
}

func (db *DB) valueLogRecordLengthForRewriteInSet(ptr page.ValuePtr, set *valuelog.Set) (uint32, error) {
	hint := page.ValuePtrRecordLength(ptr)
	if !valueLogRecordLengthNeedsHeader(ptr, hint) {
		return hint, nil
	}
	if ptr.Offset < 4 {
		return 0, fmt.Errorf("vlog-rewrite: invalid pointer offset %d", ptr.Offset)
	}
	if set != nil {
		if f := set.Files[ptr.FileID]; f != nil {
			if r := f.ReaderAt(); r != nil {
				start := int64(ptr.Offset - 4)
				return readValueLogRecordLengthFromHeader(r, start)
			}
		}
	}
	if db == nil || db.valueLogManager == nil {
		return 0, fmt.Errorf("vlog-rewrite: value-log manager unavailable")
	}
	currentSet := db.valueLogManager.CurrentSetNoRefresh()
	if currentSet == nil || currentSet.Files[ptr.FileID] == nil {
		if currentSet != nil {
			_ = db.valueLogManager.Release(currentSet)
		}
		if err := db.valueLogManager.Refresh(); err != nil {
			return 0, err
		}
		currentSet = db.valueLogManager.CurrentSetNoRefresh()
	}
	if currentSet == nil {
		return 0, fmt.Errorf("vlog-rewrite: value-log set unavailable")
	}
	defer func() { _ = db.valueLogManager.Release(currentSet) }()
	f := currentSet.Files[ptr.FileID]
	var r io.ReaderAt
	if f != nil {
		r = f.ReaderAt()
	}
	if r == nil {
		return 0, fmt.Errorf("vlog-rewrite: missing segment for pointer %s", formatValueLogPtr(ptr))
	}
	start := int64(ptr.Offset - 4)
	return readValueLogRecordLengthFromHeader(r, start)
}

type rewriteSourceSegment struct {
	fileID        uint32
	liveBytes     int64
	staleBytes    int64
	staleRatio    float64
	staleEligible bool
	codecUpgrade  bool
	consolidation bool
}

type rewriteCoalesceCandidate struct {
	fileID    uint32
	liveBytes int64
	copyBytes int64
}

func isRewriteLaneReserved(lane uint32, reserved []uint32) bool {
	for _, r := range reserved {
		if r == lane {
			return true
		}
	}
	return false
}

// isCoalesceableRewriteLane reports whether lane is a non-primary, non-system,
// non-leaf rewrite lane that is not currently reserved for an active producer
// or subsystem. This covers both the default lane (253) and historical spilled
// rewrite lanes (e.g. 125..252).
func isCoalesceableRewriteLane(lane uint32, reserved []uint32) bool {
	if lane == 0 || lane == valuelog.SystemLaneID || lane == rewriteLeafLogLaneID {
		return false
	}
	return !isRewriteLaneReserved(lane, reserved)
}

func isPrimaryConsolidationLane(lane uint32, reserved []uint32) bool {
	if lane == 0 {
		return true
	}
	if lane == valuelog.SystemLaneID || lane == rewriteLeafLogLaneID || lane == defaultRewriteLaneID {
		return false
	}
	return isRewriteLaneReserved(lane, reserved)
}

func (db *DB) currentWritableFileIDSet() map[uint32]struct{} {
	if db == nil || db.valueLogManager == nil {
		return nil
	}
	ids := db.valueLogManager.CurrentWritableFileIDs()
	out := make(map[uint32]struct{}, len(ids))
	for _, id := range ids {
		if id != 0 {
			out[id] = struct{}{}
		}
	}
	return out
}

func effectiveRewriteCoalesceTargetBytes(opts ValueLogRewriteOnlineOptions) int64 {
	if opts.coalesceTargetSegmentBytes > 0 {
		return opts.coalesceTargetSegmentBytes
	}
	if opts.MaxSegmentBytes > 0 {
		return opts.MaxSegmentBytes
	}
	return defaultValueLogRewriteSegmentBytes
}

func rewriteCoalesceMaxSegmentBytesForTarget(targetSegBytes int64) int64 {
	return rewriteCoalesceMaxSegmentBytesForTargetAndInventory(targetSegBytes, 0, 0)
}

func rewriteCoalesceMaxSegmentBytesForTargetAndInventory(targetSegBytes int64, totalVlogBytes int64, totalVlogSegs int) int64 {
	return rewriteCoalesceMaxSegmentBytesForTargetInventoryAndThreshold(
		targetSegBytes,
		totalVlogBytes,
		totalVlogSegs,
		adaptiveVlogTargetSegmentCount(),
	)
}

func rewriteCoalesceMaxSegmentBytesForTargetInventoryAndThreshold(targetSegBytes int64, totalVlogBytes int64, totalVlogSegs, minSegCount int) int64 {
	if targetSegBytes <= 0 {
		return 0
	}
	return adaptiveValueLogCoalesceMaxBytesWithMinSegs(totalVlogBytes, totalVlogSegs, minSegCount, defaultRewriteCoalesceMaxSegmentBytes, targetSegBytes)
}

// HasSmallRewriteLaneCoalesceCandidates performs a cheap in-memory inventory
// check (no reachability scan) for at least two sealed, local, non-protected,
// small unreserved rewrite-lane segments eligible for coalescing under opts.
func effectiveConsolidateSmallPrimaryLimits(opts ValueLogRewriteOnlineOptions, targetSegBytes int64, totalVlogBytes int64, totalVlogSegs int) (maxBytes int64, minCount int, standaloneCount int) {
	if opts.consolidateSmallPrimarySegmentsMaxBytes > 0 {
		minCount = opts.consolidateSmallPrimarySegmentsMinCount
		if minCount <= 0 {
			minCount = compactStorageFullConsolidateSmallValueLogMinCount
		}
		standaloneCount = opts.consolidateSmallPrimarySegmentsStandaloneCount
		if standaloneCount < minCount {
			standaloneCount = compactStorageFullConsolidateSmallValueLogStandaloneCount
		}
		if standaloneCount < minCount {
			standaloneCount = minCount
		}
		return opts.consolidateSmallPrimarySegmentsMaxBytes, minCount, standaloneCount
	}
	if !opts.AllowSmallPrimarySegmentConsolidation {
		return 0, 0, 0
	}
	if targetSegBytes > 0 && targetSegBytes <= compactStorageFullConsolidateSmallValueLogMinCapBytes {
		return 0, 0, 0
	}
	minCount = opts.consolidateSmallPrimarySegmentsMinCount
	if minCount <= 0 {
		minCount = compactStorageFullConsolidateSmallValueLogMinCount
	}
	standaloneCount = opts.consolidateSmallPrimarySegmentsStandaloneCount
	if standaloneCount < minCount {
		standaloneCount = compactStorageFullConsolidateSmallValueLogStandaloneCount
	}
	if standaloneCount < minCount {
		standaloneCount = minCount
	}
	minSegCount := adaptiveVlogTargetSegmentCount()
	if !isFollowUpCoalesceOnlyOptions(opts, opts.MinSegmentStaleBytes) {
		minSegCount = adaptiveVlogCompactFullSegmentThreshold()
	}
	maxBytes = adaptiveValueLogCoalesceMaxBytesWithMinSegs(totalVlogBytes, totalVlogSegs, minSegCount, compactStorageFullConsolidateSmallValueLogMaxBytes, targetSegBytes)
	return maxBytes, minCount, standaloneCount
}

func (db *DB) SmallRewriteLaneCoalesceSaturated() bool {
	if db == nil {
		return false
	}
	db.rewriteCoalesceSkipMu.Lock()
	saturated := db.rewriteCoalesceSaturatedUntil.After(time.Now())
	db.rewriteCoalesceSkipMu.Unlock()
	return saturated
}

func (db *DB) HasSmallRewriteLaneCoalesceCandidates(opts ValueLogRewriteOnlineOptions) bool {
	if db == nil || db.valueLogManager == nil {
		return false
	}
	db.rewriteCoalesceSkipMu.Lock()
	saturated := db.rewriteCoalesceSaturatedUntil.After(time.Now())
	db.rewriteCoalesceSkipMu.Unlock()
	if saturated {
		return false
	}
	reservedLanes := db.valueLogManager.ReservedRewriteLanes()
	writable := db.currentWritableFileIDSet()
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		return false
	}
	defer func() { _ = db.valueLogManager.Release(set) }()
	files := db.valueOnlyValueLogFiles(set.Files)
	if len(files) < 2 {
		return false
	}
	totalVlogBytes, totalVlogSegs, _ := vlogInventoryBytesAndCountCtx(nil, files, nil, true)
	targetSegBytes := db.effectiveValueLogRewriteMaxSegmentBytes(opts)
	followUpOnly := isFollowUpCoalesceOnlyOptions(opts, opts.MinSegmentStaleBytes)
	if followUpOnly {
		targetSegBytes = clampFollowUpCoalesceTargetBytes(targetSegBytes, totalVlogBytes)
	}
	coalesceMinSegCount := adaptiveVlogTargetSegmentCount()
	if !opts.coalesceOnlyPass && !followUpOnly && opts.AllowSmallPrimarySegmentConsolidation && opts.consolidateSmallPrimarySegmentsMaxBytes == 0 {
		coalesceMinSegCount = adaptiveVlogCompactFullSegmentThreshold()
	}
	smallCoalesceMaxBytes := rewriteCoalesceMaxSegmentBytesForTargetInventoryAndThreshold(targetSegBytes, totalVlogBytes, totalVlogSegs, coalesceMinSegCount)
	smallPrimaryMaxBytes, _, smallPrimaryStandaloneCount := effectiveConsolidateSmallPrimaryLimits(opts, targetSegBytes, totalVlogBytes, totalVlogSegs)
	if smallCoalesceMaxBytes <= 0 && smallPrimaryMaxBytes <= 0 {
		return false
	}
	active := currentValueLogIDs(&valuelog.Set{Files: files})
	protectedIDs := make(map[uint32]struct{})
	if len(opts.ProtectedPaths) > 0 {
		protectedPaths := make(map[string]struct{}, len(opts.ProtectedPaths))
		for _, path := range opts.ProtectedPaths {
			if path != "" {
				protectedPaths[path] = struct{}{}
			}
		}
		for id, f := range files {
			if f == nil || f.Path == "" {
				continue
			}
			if _, ok := protectedPaths[f.Path]; ok {
				protectedIDs[id] = struct{}{}
			}
		}
		if !opts.RotateActiveSegments {
			if recent := recentValueLogIDsForProtectedPaths(&valuelog.Set{Files: files}, valueLogKeepRecentSegmentsPerLane, opts.ProtectedPaths); len(recent) > 0 {
				for id := range recent {
					if opts.AllowRemoteRehydration {
						if rf := files[id]; rf != nil && rf.IsRemote() {
							continue
						}
					}
					protectedIDs[id] = struct{}{}
				}
			}
		}
	}
	now := time.Now()
	eligible := 0
	eligiblePrimary := 0
	for id, f := range files {
		if f == nil || f.IsRemote() {
			continue
		}
		lane, _ := valuelog.DecodeFileID(id)
		if _, ok := writable[id]; ok {
			continue
		}
		if _, ok := active[id]; ok && (writable == nil || lane == defaultRewriteLaneID || isPrimaryConsolidationLane(lane, reservedLanes)) {
			continue
		}
		if _, ok := protectedIDs[id]; ok {
			continue
		}
		size := f.SizeBestEffort()
		if size <= 0 {
			continue
		}
		checkRewrite := smallCoalesceMaxBytes > 0 && isCoalesceableRewriteLane(lane, reservedLanes) && size <= smallCoalesceMaxBytes
		checkPrimary := smallPrimaryMaxBytes > 0 && isPrimaryConsolidationLane(lane, reservedLanes) && size <= smallPrimaryMaxBytes
		if !checkRewrite && !checkPrimary {
			continue
		}
		if opts.MinSegmentAge > 0 && f.Path != "" {
			if info, err := os.Stat(f.Path); err == nil && now.Sub(info.ModTime()) < opts.MinSegmentAge {
				continue
			}
		}
		if checkRewrite {
			eligible++
			if eligible >= 2 {
				return true
			}
		}
		if checkPrimary {
			eligiblePrimary++
			if smallPrimaryStandaloneCount > 0 && eligiblePrimary >= smallPrimaryStandaloneCount {
				return true
			}
		}
	}
	return false
}

func (db *DB) effectiveValueLogRewriteMaxSegmentBytes(opts ValueLogRewriteOnlineOptions) int64 {
	maxBytes := opts.MaxSegmentBytes
	if maxBytes <= 0 {
		maxBytes = defaultValueLogRewriteSegmentBytes
		if effectiveRewriteTier(opts.compressionTier) == compresspolicy.TierColdCompact &&
			db != nil && db.valueLogGenerationPolicy == ValueLogGenerationHotWarmCold && db.valueLogColdSegmentTarget > 0 {
			maxBytes = min(maxBytes, db.valueLogColdSegmentTarget)
		}
	}
	if db != nil && db.indexPackedValuePtr {
		const packedMax = int64(^uint32(0)) - 4
		if maxBytes > packedMax {
			maxBytes = packedMax
		}
	}
	return maxBytes
}

// selectRewriteCoalesceAdditions returns additional small sealed rewrite-lane
// segment IDs to coalesce into the current pass while strictly avoiding
// single-segment self-rewrites, respecting MaxSourceSegments/MaxSourceBytes/
// MaxCopiedBytes/targetSegBytes, and bounding rewrite amplification on skewed
// sizes.
func selectRewriteCoalesceAdditions(
	pool []rewriteCoalesceCandidate,
	selected map[uint32]struct{},
	selectedBytes int64,
	maxSourceSegments int,
	maxSourceBytes int64,
	maxCopiedBytes int64,
	targetSegBytes int64,
) []uint32 {
	if len(pool) < rewriteCoalesceMinCount || targetSegBytes <= 0 {
		return nil
	}
	var (
		unselected       []rewriteCoalesceCandidate
		alreadyCount     int
		alreadyBytes     int64
		alreadyCopyBytes int64
	)
	for _, c := range pool {
		copyBytes := c.copyBytes
		if copyBytes <= 0 {
			copyBytes = c.liveBytes
		}
		if _, ok := selected[c.fileID]; ok {
			alreadyCount++
			alreadyBytes += c.liveBytes
			alreadyCopyBytes += copyBytes
			continue
		}
		c.copyBytes = copyBytes
		unselected = append(unselected, c)
	}
	if len(unselected) == 0 || alreadyCount+len(unselected) < rewriteCoalesceMinCount {
		return nil
	}
	remainingSlots := -1
	if maxSourceSegments > 0 {
		remainingSlots = maxSourceSegments - len(selected)
		if remainingSlots <= 0 {
			return nil
		}
	}
	// Sort ascending by live bytes (then fileID) so small peers buddy up
	// without repeatedly rewriting a much larger segment.
	sort.SliceStable(unselected, func(i, j int) bool {
		if unselected[i].liveBytes != unselected[j].liveBytes {
			return unselected[i].liveBytes < unselected[j].liveBytes
		}
		return unselected[i].fileID < unselected[j].fileID
	})
	// Always try the peer-ratio-guarded pass first so a viable small group
	// never drags in a much larger outlier solely because >=4 segments exist.
	// Only fall back to standalone mode when the guarded pass finds no group.
	if picked := pickRewriteCoalesceGroup(unselected, alreadyCount, alreadyBytes, alreadyCopyBytes, selectedBytes, maxSourceBytes, maxCopiedBytes, remainingSlots, targetSegBytes, false); len(picked) > 0 {
		return picked
	}
	if len(unselected) >= rewriteCoalesceStandaloneCount {
		return pickRewriteCoalesceGroup(unselected, alreadyCount, alreadyBytes, alreadyCopyBytes, selectedBytes, maxSourceBytes, maxCopiedBytes, remainingSlots, targetSegBytes, true)
	}
	return nil
}

func pickRewriteCoalesceGroup(
	unselected []rewriteCoalesceCandidate,
	alreadyCount int,
	alreadyBytes int64,
	alreadyCopyBytes int64,
	selectedBytes int64,
	maxSourceBytes int64,
	maxCopiedBytes int64,
	remainingSlots int,
	targetSegBytes int64,
	allowSkewedStandalone bool,
) []uint32 {
	if maxCopiedBytes <= 0 || alreadyCount > 0 {
		picked, _, _ := pickRewriteCoalesceGroupOnce(unselected, alreadyCount, alreadyBytes, alreadyCopyBytes, selectedBytes, maxSourceBytes, maxCopiedBytes, remainingSlots, targetSegBytes, allowSkewedStandalone)
		return picked
	}
	n := len(unselected)
	if n < rewriteCoalesceMinCount {
		return nil
	}
	maxLiveForGroup := targetSegBytes
	if maxSourceBytes > 0 {
		remSource := maxSourceBytes - selectedBytes
		if remSource < maxLiveForGroup {
			maxLiveForGroup = remSource
		}
	}
	if maxLiveForGroup <= 0 {
		return nil
	}
	// Build an O(n log n) sparse table over copyBytes so each candidate checks
	// the exact interval [start+1, r] (excluding earlier outliers) in O(1)
	// against both maxLiveForGroup and maxCopiedBytes.
	levels := bits.Len(uint(n))
	rmq := make([][]int64, levels)
	rmq[0] = make([]int64, n)
	for i := 0; i < n; i++ {
		rmq[0][i] = unselected[i].copyBytes
	}
	for k := 1; k < levels; k++ {
		step := 1 << (k - 1)
		width := n - (1 << k) + 1
		row := make([]int64, width)
		prev := rmq[k-1]
		for i := 0; i < width; i++ {
			a, b := prev[i], prev[i+step]
			if b < a {
				row[i] = b
			} else {
				row[i] = a
			}
		}
		rmq[k] = row
	}
	queryMinCopy := func(lo, hi int) int64 {
		k := bits.Len(uint(hi-lo+1)) - 1
		a := rmq[k][lo]
		b := rmq[k][hi-(1<<k)+1]
		if b < a {
			return b
		}
		return a
	}
	hasTried := false
	var minTriedCopyBytes int64
	for start := 0; start < n-1; start++ {
		if n-start < rewriteCoalesceMinCount {
			break
		}
		candLive := unselected[start].liveBytes
		if candLive > maxLiveForGroup {
			break
		}
		maxPeerLive := maxLiveForGroup - candLive
		r := sort.Search(n, func(i int) bool {
			return unselected[i].liveBytes > maxPeerLive
		}) - 1
		if r <= start {
			continue
		}
		bestPeerCopy := queryMinCopy(start+1, r)
		copyBytes := unselected[start].copyBytes
		if copyBytes > maxCopiedBytes || bestPeerCopy > maxCopiedBytes-copyBytes {
			continue
		}
		if hasTried && copyBytes >= minTriedCopyBytes {
			continue
		}
		picked, seedCopy, hasSeed := pickRewriteCoalesceGroupOnce(unselected[start:], 0, 0, 0, selectedBytes, maxSourceBytes, maxCopiedBytes, remainingSlots, targetSegBytes, allowSkewedStandalone)
		if len(picked) > 0 {
			return picked
		}
		if hasSeed && (!hasTried || seedCopy < minTriedCopyBytes) {
			hasTried = true
			minTriedCopyBytes = seedCopy
		}
	}
	return nil
}

func pickRewriteCoalesceGroupOnce(
	unselected []rewriteCoalesceCandidate,
	alreadyCount int,
	alreadyBytes int64,
	alreadyCopyBytes int64,
	selectedBytes int64,
	maxSourceBytes int64,
	maxCopiedBytes int64,
	remainingSlots int,
	targetSegBytes int64,
	allowSkewedStandalone bool,
) ([]uint32, int64, bool) {
	var picked []uint32
	var seedCopyBytes int64
	hasSeed := false
	curSelectedBytes := selectedBytes
	curCopyBytes := alreadyCopyBytes
	curOutputBytes := alreadyBytes
	groupLiveSum := alreadyBytes
	groupCount := alreadyCount
	for _, c := range unselected {
		if remainingSlots >= 0 && len(picked) >= remainingSlots {
			break
		}
		if maxSourceBytes > 0 && curSelectedBytes+c.liveBytes > maxSourceBytes {
			break
		}
		if maxCopiedBytes > 0 && curCopyBytes+c.copyBytes > maxCopiedBytes {
			continue
		}
		if curOutputBytes+c.liveBytes > targetSegBytes {
			if groupCount >= rewriteCoalesceMinCount {
				break
			}
			continue
		}
		if !allowSkewedStandalone && groupCount > 0 && c.liveBytes > 0 {
			// Overflow-safe check for groupLiveSum * denom < c.liveBytes.
			minPeerSum := (c.liveBytes + rewriteCoalesceMinPeerRatioDenom - 1) / rewriteCoalesceMinPeerRatioDenom
			if groupLiveSum < minPeerSum {
				if alreadyCount == 0 && len(picked) == 1 {
					// Discard the tiny singleton outlier and try starting a new
					// group at this larger candidate so comparable peers (e.g.
					// [100 KiB, 1 MiB, 1 MiB]) can still coalesce.
					picked = picked[:0]
					curSelectedBytes = selectedBytes
					curCopyBytes = 0
					curOutputBytes = 0
					groupLiveSum = 0
					groupCount = 0
					hasSeed = false
				} else {
					break
				}
			}
		}
		if len(picked) == 0 && alreadyCount == 0 {
			seedCopyBytes = c.copyBytes
			hasSeed = true
		}
		picked = append(picked, c.fileID)
		curSelectedBytes += c.liveBytes
		curCopyBytes += c.copyBytes
		curOutputBytes += c.liveBytes
		groupLiveSum += c.liveBytes
		groupCount++
	}
	if len(picked) == 0 || groupCount < rewriteCoalesceMinCount {
		return nil, seedCopyBytes, hasSeed
	}
	return picked, seedCopyBytes, hasSeed
}

func selectRewriteSourceSegments(opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File, active map[uint32]struct{}, liveByID map[uint32]int64) map[uint32]struct{} {
	selected, _ := selectRewriteSourceSegmentsWithStats(opts, files, active, liveByID)
	return selected
}

func selectRewriteSourceSegmentsWithStats(opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File, active map[uint32]struct{}, liveByID map[uint32]int64) (map[uint32]struct{}, rewriteSourceSelectionStats) {
	selected, stats, _ := selectRewriteSourceSegmentsWithStatsForCodec(context.Background(), opts, files, active, liveByID, false)
	return selected, stats
}

func selectRewriteSourceSegmentsWithStatsForCodec(ctx context.Context, opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File, active map[uint32]struct{}, liveByID map[uint32]int64, targetIsZSTD bool) (map[uint32]struct{}, rewriteSourceSelectionStats, error) {
	return selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx, opts, files, active, liveByID, targetIsZSTD, nil)
}

func selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx context.Context, opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File, active map[uint32]struct{}, liveByID map[uint32]int64, targetIsZSTD bool, knownSizes map[uint32]int64) (map[uint32]struct{}, rewriteSourceSelectionStats, error) {
	var stats rewriteSourceSelectionStats

	minStaleRatio := normalizeStaleRatio(opts.MinSegmentStaleRatio)
	minStaleBytes := opts.MinSegmentStaleBytes
	minStaleBytesCapRatio := normalizeStaleRatio(opts.MinSegmentStaleBytesCapRatio)
	maxSourceSegments := opts.MaxSourceSegments
	maxSourceBytes := opts.MaxSourceBytes
	minSegmentAge := opts.MinSegmentAge
	now := time.Now()
	protectedIDs := make(map[uint32]struct{})
	if len(opts.ProtectedPaths) > 0 && len(files) > 0 {
		protectedPaths := make(map[string]struct{}, len(opts.ProtectedPaths))
		for _, path := range opts.ProtectedPaths {
			if path == "" {
				continue
			}
			protectedPaths[path] = struct{}{}
		}
		for id, f := range files {
			if f == nil || f.Path == "" {
				continue
			}
			if _, ok := protectedPaths[f.Path]; ok {
				protectedIDs[id] = struct{}{}
			}
		}
		if !opts.RotateActiveSegments {
			if recent := recentValueLogIDsForProtectedPaths(&valuelog.Set{Files: files}, valueLogKeepRecentSegmentsPerLane, opts.ProtectedPaths); len(recent) > 0 {
				for id := range recent {
					// Mounted immutable remote segments are never active local
					// writers; when AllowRemoteRehydration is enabled, do not
					// let recent-segment protection block rehydrating them.
					if opts.AllowRemoteRehydration {
						if rf := files[id]; rf != nil && rf.IsRemote() {
							continue
						}
					}
					protectedIDs[id] = struct{}{}
				}
			}
		}
	}

	candidateFileIDs := make([]uint32, 0, len(files))
	if len(opts.SourceFileIDs) > 0 {
		candidateFileIDs = make([]uint32, 0, len(opts.SourceFileIDs))
		seen := make(map[uint32]struct{}, len(opts.SourceFileIDs))
		for _, id := range opts.SourceFileIDs {
			if _, ok := files[id]; !ok {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			candidateFileIDs = append(candidateFileIDs, id)
		}
	} else {
		candidateFileIDs = make([]uint32, 0, len(files))
		for id := range files {
			candidateFileIDs = append(candidateFileIDs, id)
		}
	}

	candidates := make([]rewriteSourceSegment, 0, len(candidateFileIDs))
	var smallPrimaryCandidates []rewriteSourceSegment
	explicitSources := len(opts.SourceFileIDs) > 0
	explicitChunks := len(opts.SourceChunks) > 0
	coalesceAllowed := !opts.disableSmallRewriteLaneCoalesce && (opts.AllowSmallRewriteLaneCoalesce || (minStaleRatio <= 0 && minStaleBytes <= 0))
	targetSegBytes := effectiveRewriteCoalesceTargetBytes(opts)
	followUpCoalesceOnly := isFollowUpCoalesceOnlyOptions(opts, minStaleBytes)
	needsAdaptiveInventory := !explicitSources && !explicitChunks &&
		(coalesceAllowed || (opts.AllowSmallPrimarySegmentConsolidation && opts.consolidateSmallPrimarySegmentsMaxBytes == 0))
	var (
		totalVlogBytes int64
		totalVlogSegs  int
	)
	if needsAdaptiveInventory {
		var invErr error
		totalVlogBytes, totalVlogSegs, invErr = vlogInventoryBytesAndCountCtx(ctx, files, knownSizes, false)
		if invErr != nil {
			return nil, stats, invErr
		}
		if followUpCoalesceOnly {
			targetSegBytes = clampFollowUpCoalesceTargetBytes(targetSegBytes, totalVlogBytes)
		}
	}
	coalesceMinSegCount := adaptiveVlogTargetSegmentCount()
	if !opts.coalesceOnlyPass && !followUpCoalesceOnly && opts.AllowSmallPrimarySegmentConsolidation && opts.consolidateSmallPrimarySegmentsMaxBytes == 0 {
		coalesceMinSegCount = adaptiveVlogCompactFullSegmentThreshold()
	}
	smallCoalesceMaxBytes := rewriteCoalesceMaxSegmentBytesForTargetInventoryAndThreshold(targetSegBytes, totalVlogBytes, totalVlogSegs, coalesceMinSegCount)
	smallPrimaryMaxBytes, smallPrimaryMinCount, smallPrimaryStandaloneCount := effectiveConsolidateSmallPrimaryLimits(opts, targetSegBytes, totalVlogBytes, totalVlogSegs)
	allowFullCoPack := !explicitSources && !explicitChunks && !opts.coalesceOnlyPass && !followUpCoalesceOnly && smallPrimaryMaxBytes > 0
	var coalescePool []rewriteCoalesceCandidate
	var coalesceSizes map[uint32]int64
	for _, id := range candidateFileIDs {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
		}
		f := files[id]
		if f == nil {
			continue
		}
		sealedSingletonSpill := false
		if !explicitSources {
			if _, ok := protectedIDs[id]; ok {
				continue
			}
			if _, ok := active[id]; ok {
				if liveByID != nil && opts.coalesceWritableFileIDs != nil && !explicitChunks && coalesceAllowed && !f.IsRemote() && smallCoalesceMaxBytes > 0 {
					if segLane, _ := valuelog.DecodeFileID(id); segLane != defaultRewriteLaneID && isCoalesceableRewriteLane(segLane, opts.reservedRewriteLanes) {
						if _, isWritable := opts.coalesceWritableFileIDs[id]; !isWritable {
							sealedSingletonSpill = true
						}
					}
				}
				if !sealedSingletonSpill {
					continue
				}
			}
		}
		var size int64
		if sz, ok := knownSizes[id]; ok {
			size = sz
		} else {
			size = fileSize(f)
		}
		if size <= 0 {
			continue
		}
		if minSegmentAge > 0 && !f.IsRemote() && f.Path != "" {
			if info, err := os.Stat(f.Path); err == nil {
				if age := now.Sub(info.ModTime()); age < minSegmentAge {
					liveBytes := liveByID[id]
					if liveBytes < 0 {
						liveBytes = 0
					}
					if liveBytes > size {
						liveBytes = size
					}
					staleBytes := size - liveBytes
					stats.ageBlockedSegments++
					stats.ageBlockedBytesTotal += size
					stats.ageBlockedBytesLive += liveBytes
					stats.ageBlockedBytesStale += staleBytes
					remaining := minSegmentAge - age
					if remaining < 0 {
						remaining = 0
					}
					if stats.ageBlockedMinRemainingAge == 0 || remaining < stats.ageBlockedMinRemainingAge {
						stats.ageBlockedMinRemainingAge = remaining
					}
					continue
				}
			} else if !os.IsNotExist(err) {
				// Keep the candidate when age is unknown rather than silently
				// suppressing rewrite work based on a failed stat call.
			}
		}
		if explicitSources && liveByID == nil {
			candidates = append(candidates, rewriteSourceSegment{
				fileID:    id,
				liveBytes: size,
			})
			continue
		}
		if liveByID == nil {
			candidates = append(candidates, rewriteSourceSegment{
				fileID:    id,
				liveBytes: size,
			})
			continue
		}
		liveBytes := liveByID[id]
		if liveBytes < 0 {
			liveBytes = 0
		}
		if liveBytes > size {
			liveBytes = size
		}
		// Fully dead local segments should be reclaimed by GC, not repeatedly
		// selected for rewrite work that has nothing left to copy. Mounted
		// remote segments are never deleted by ValueLogGC, so when
		// AllowRemoteRehydration is enabled allow 0-live remote segments to be
		// selected and reported in RetiredRemoteSegmentIDs/Paths.
		if liveBytes == 0 && !(opts.AllowRemoteRehydration && f.IsRemote()) {
			continue
		}
		staleBytes := size - liveBytes
		staleRatio := float64(staleBytes) / float64(size)
		effectiveMinStaleBytes := minStaleBytes
		if minStaleBytesCapRatio > 0 {
			capBytes := int64(math.Ceil(float64(size) * minStaleBytesCapRatio))
			if capBytes < 1 {
				capBytes = 1
			}
			if effectiveMinStaleBytes > capBytes {
				effectiveMinStaleBytes = capBytes
			}
		}
		staleEligible := true
		if !opts.RotateActiveSegments && staleBytes <= 0 {
			staleEligible = false
		}
		if minStaleRatio > 0 && staleRatio < minStaleRatio {
			staleEligible = false
		}
		if effectiveMinStaleBytes > 0 && staleBytes < effectiveMinStaleBytes {
			staleEligible = false
		}
		codecUpgrade := false
		if !opts.coalesceOnlyPass && opts.CodecUpgradeToZSTD && targetIsZSTD && !f.IsRemote() && liveBytes > 0 {
			hasMinLZ, scanErr := valueLogFileHasMinLZFramesWithSize(ctx, f, size)
			if scanErr != nil {
				if errors.Is(scanErr, context.Canceled) || errors.Is(scanErr, context.DeadlineExceeded) {
					return nil, stats, scanErr
				}
				// Transient ReadAt I/O error: do not cache a false negative;
				// leave codecUpgrade false for this pass so the next scan retries.
			} else if hasMinLZ {
				promoIntent := compresspolicy.Intent{
					Goal: compresspolicy.GoalAuto,
					Tier: effectiveRewriteTier(opts.compressionTier),
				}
				if opts.promotionIntent != nil {
					promoIntent = *opts.promotionIntent
				}
				decision, probed, promoErr := evaluateValueLogFilePromotion(ctx, f, promoIntent)
				if promoErr != nil {
					if errors.Is(promoErr, context.Canceled) || errors.Is(promoErr, context.DeadlineExceeded) {
						return nil, stats, promoErr
					}
					// Transient ReadAt I/O error during probe: leave false and retry next scan.
				} else if probed {
					if decision.ShouldRewrite && decision.Action == compresspolicy.PromotionUpgrade && compresspolicy.IsZSTDCodec(decision.TargetCodec) {
						codecUpgrade = true
					} else if decision.Incompressible {
						stats.codecUpgradeSkippedIncompressible++
					} else {
						stats.codecUpgradeSkippedPareto++
					}
				}
			}
		}
		if !explicitSources && !explicitChunks && coalesceAllowed && !f.IsRemote() && smallCoalesceMaxBytes > 0 && size <= smallCoalesceMaxBytes && liveBytes > 0 {
			if segLane, _ := valuelog.DecodeFileID(id); isCoalesceableRewriteLane(segLane, opts.reservedRewriteLanes) {
				copyBytes := liveBytes
				if opts.coalesceCopyBytesByID != nil {
					if cb, ok := opts.coalesceCopyBytesByID[id]; ok {
						copyBytes = cb
					}
				}
				coalescePool = append(coalescePool, rewriteCoalesceCandidate{
					fileID:    id,
					liveBytes: liveBytes,
					copyBytes: copyBytes,
				})
				if coalesceSizes == nil {
					coalesceSizes = make(map[uint32]int64)
				}
				coalesceSizes[id] = size
			}
		}
		if opts.coalesceOnlyPass || sealedSingletonSpill || (!staleEligible && !codecUpgrade) {
			if !opts.coalesceOnlyPass && !sealedSingletonSpill && !explicitSources && !explicitChunks && smallPrimaryMaxBytes > 0 && !f.IsRemote() && liveBytes > 0 && size <= smallPrimaryMaxBytes {
				if lane, _ := valuelog.DecodeFileID(id); isPrimaryConsolidationLane(lane, opts.reservedRewriteLanes) {
					smallPrimaryCandidates = append(smallPrimaryCandidates, rewriteSourceSegment{
						fileID:        id,
						liveBytes:     liveBytes,
						staleBytes:    staleBytes,
						staleRatio:    staleRatio,
						consolidation: true,
					})
				}
			}
			continue
		}
		candidates = append(candidates, rewriteSourceSegment{
			fileID:        id,
			liveBytes:     liveBytes,
			staleBytes:    staleBytes,
			staleRatio:    staleRatio,
			staleEligible: staleEligible,
			codecUpgrade:  codecUpgrade,
		})
	}

	if !opts.coalesceOnlyPass && !explicitSources && !explicitChunks && smallPrimaryMaxBytes > 0 && len(smallPrimaryCandidates) > 0 {
		if !(followUpCoalesceOnly && len(coalescePool) >= rewriteCoalesceMinCount) {
			hasCoPackRewritePeers := allowFullCoPack && len(coalescePool) >= rewriteCoalesceMinCount
			if ((len(candidates) > 0 || hasCoPackRewritePeers) && len(smallPrimaryCandidates) >= smallPrimaryMinCount) ||
				(len(candidates) == 0 && len(smallPrimaryCandidates) >= smallPrimaryStandaloneCount) ||
				(hasCoPackRewritePeers && len(candidates) == 0 && len(smallPrimaryCandidates)+len(coalescePool) >= smallPrimaryStandaloneCount) {
				candidates = append(candidates, smallPrimaryCandidates...)
			}
		}
	}

	if len(candidates) == 0 && len(coalescePool) < rewriteCoalesceMinCount {
		return map[uint32]struct{}{}, stats, nil
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		a := candidates[i]
		b := candidates[j]
		if a.staleEligible != b.staleEligible {
			return a.staleEligible
		}
		if !a.staleEligible && a.consolidation != b.consolidation {
			return !a.consolidation
		}
		if a.staleRatio != b.staleRatio {
			return a.staleRatio > b.staleRatio
		}
		if a.staleBytes != b.staleBytes {
			return a.staleBytes > b.staleBytes
		}
		if a.staleBytes == 0 && b.staleBytes == 0 {
			if a.codecUpgrade != b.codecUpgrade {
				return a.codecUpgrade
			}
			if a.codecUpgrade {
				return a.fileID < b.fileID
			}
		}
		if a.liveBytes != b.liveBytes {
			return a.liveBytes < b.liveBytes
		}
		return a.fileID < b.fileID
	})

	selected := make(map[uint32]struct{}, len(candidates))
	var selectedBytes int64
	var selectedCopyBytes int64
	copyBytesForFile := func(fileID uint32, fallbackLive int64) int64 {
		if opts.coalesceCopyBytesByID != nil {
			if cb, ok := opts.coalesceCopyBytesByID[fileID]; ok && cb > 0 {
				return cb
			}
		}
		return fallbackLive
	}
	for _, candidate := range candidates {
		if _, dup := selected[candidate.fileID]; dup {
			continue
		}
		candCopy := copyBytesForFile(candidate.fileID, candidate.liveBytes)
		if !explicitSources {
			if maxSourceSegments > 0 && len(selected) >= maxSourceSegments {
				break
			}
			if maxSourceBytes > 0 {
				next := selectedBytes + candidate.liveBytes
				if next > maxSourceBytes && len(selected) > 0 {
					continue
				}
			}
			if opts.MaxCopiedBytes > 0 && selectedCopyBytes+candCopy > opts.MaxCopiedBytes && (candidate.consolidation || len(selected) > 0) {
				continue
			}
		}
		selected[candidate.fileID] = struct{}{}
		selectedBytes += candidate.liveBytes
		selectedCopyBytes += candCopy
		if candidate.codecUpgrade {
			if stats.codecUpgradeIDs == nil {
				stats.codecUpgradeIDs = make(map[uint32]struct{})
			}
			stats.codecUpgradeIDs[candidate.fileID] = struct{}{}
		}
		if candidate.consolidation && followUpCoalesceOnly {
			if stats.coalesceOnlyIDs == nil {
				stats.coalesceOnlyIDs = make(map[uint32]struct{})
			}
			stats.coalesceOnlyIDs[candidate.fileID] = struct{}{}
		}
	}
	selectedHasNonCoalescePool := false
	if len(selected) > 0 && len(coalescePool) > 0 {
		coalescePoolIDs := make(map[uint32]struct{}, len(coalescePool))
		for _, c := range coalescePool {
			coalescePoolIDs[c.fileID] = struct{}{}
		}
		for id := range selected {
			if _, ok := coalescePoolIDs[id]; !ok {
				selectedHasNonCoalescePool = true
				break
			}
		}
	}
	selectedHasUnrelatedStale := selectedHasNonCoalescePool && !allowFullCoPack
	if selectedHasUnrelatedStale && !explicitSources && !explicitChunks && !opts.coalesceOnlyPass && coalesceAllowed && !opts.coalesceSaturated && len(coalescePool) >= rewriteCoalesceMinCount-1 {
		stats.skippedCoalesceForUnrelatedStale = true
	}
	if !selectedHasUnrelatedStale && len(coalescePool) >= rewriteCoalesceMinCount && !(len(selected) == 0 && opts.coalesceSaturated) {
		var additions []uint32
		var coalesceGroupsAdded int
		checkCandWithShrink := func(cand []uint32) []uint32 {
			for len(cand) >= rewriteCoalesceMinCount {
				addSet := make(map[uint32]struct{}, len(cand))
				for _, id := range cand {
					addSet[id] = struct{}{}
				}
				if !rewriteCoalesceGroupSkipped(opts.coalesceSkipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(opts.BatchSize), opts.MaxCopiedBytes, addSet, coalesceSizes, liveByID) {
					return cand
				}
				if len(cand) == rewriteCoalesceMinCount {
					return nil
				}
				// Halve the candidate count (dropping largest members first,
				// floor rewriteCoalesceMinCount) so large non-reducible groups
				// converge in O(log N) passes even when >64 prefixes would fail.
				nextLen := len(cand) / 2
				if nextLen < rewriteCoalesceMinCount {
					nextLen = rewriteCoalesceMinCount
				}
				sorted := append([]uint32(nil), cand...)
				sort.Slice(sorted, func(i, j int) bool {
					li, lj := liveByID[sorted[i]], liveByID[sorted[j]]
					if li != lj {
						return li < lj
					}
					return sorted[i] < sorted[j]
				})
				cand = sorted[:nextLen]
			}
			return nil
		}
		coalesceCopyByID := make(map[uint32]int64, len(coalescePool))
		for _, c := range coalescePool {
			cp := c.copyBytes
			if cp <= 0 {
				cp = c.liveBytes
			}
			coalesceCopyByID[c.fileID] = cp
		}
		// Phase 1: prefer disjoint alternative groups (and shrunk prefixes of
		// a cached oversized group) before reusing any member of a rejected pair.
		// In CompactStorageFull (allowFullCoPack), continue co-packing disjoint
		// groups across remainingPool up to MaxSourceSegments / MaxSourceBytes /
		// MaxCopiedBytes so all eligible small rewrite-lane segments pack into
		// 64-128 MiB targets alongside primary & stale segments in one pass.
		var rejectedCands [][]uint32
		remainingPool := coalescePool
		remainingCopyBudget := func(pool []rewriteCoalesceCandidate) int64 {
			if opts.MaxCopiedBytes <= 0 {
				return 0
			}
			// selectRewriteCoalesceAdditions adds copyBytes of any already-selected
			// segments present in pool into alreadyCopyBytes, so subtract only
			// copyBytes of selected segments outside pool to avoid double-counting.
			var inPoolSelectedCopy int64
			for _, c := range pool {
				if _, ok := selected[c.fileID]; ok {
					inPoolSelectedCopy += coalesceCopyByID[c.fileID]
				}
			}
			nonPoolSelectedCopy := selectedCopyBytes - inPoolSelectedCopy
			if nonPoolSelectedCopy < 0 {
				nonPoolSelectedCopy = 0
			}
			rem := opts.MaxCopiedBytes - nonPoolSelectedCopy
			if rem <= 0 {
				return -1
			}
			return rem
		}
		stripSelectedFromRemainingPool := func() bool {
			hasSelected := false
			for _, c := range remainingPool {
				if _, ok := selected[c.fileID]; ok {
					hasSelected = true
					break
				}
			}
			if !hasSelected {
				return false
			}
			next := make([]rewriteCoalesceCandidate, 0, len(remainingPool))
			for _, c := range remainingPool {
				if _, ok := selected[c.fileID]; !ok {
					next = append(next, c)
				}
			}
			remainingPool = next
			return true
		}
		for len(remainingPool) >= rewriteCoalesceMinCount {
			remCopy := remainingCopyBudget(remainingPool)
			if remCopy < 0 {
				break
			}
			cand := selectRewriteCoalesceAdditions(remainingPool, selected, selectedBytes, maxSourceSegments, maxSourceBytes, remCopy, targetSegBytes)
			if len(cand) == 0 {
				if allowFullCoPack && stripSelectedFromRemainingPool() {
					continue
				}
				break
			}
			acceptCand := func(accepted []uint32) {
				additions = append(additions, accepted...)
				coalesceGroupsAdded++
				if allowFullCoPack {
					excludeSet := make(map[uint32]struct{}, len(accepted))
					for _, id := range accepted {
						excludeSet[id] = struct{}{}
						if _, dup := selected[id]; !dup {
							selected[id] = struct{}{}
							selectedBytes += liveByID[id]
							selectedCopyBytes += coalesceCopyByID[id]
						}
					}
					next := make([]rewriteCoalesceCandidate, 0, len(remainingPool)-len(accepted))
					for _, c := range remainingPool {
						if _, excluded := excludeSet[c.fileID]; excluded {
							continue
						}
						if _, already := selected[c.fileID]; already {
							continue
						}
						next = append(next, c)
					}
					remainingPool = next
				}
			}
			if len(opts.coalesceSkipGroups) == 0 {
				acceptCand(cand)
				if !allowFullCoPack {
					break
				}
				continue
			}
			if len(selected) > 0 && !allowFullCoPack {
				combinedSet := make(map[uint32]struct{}, len(selected)+len(cand))
				for id := range selected {
					combinedSet[id] = struct{}{}
				}
				for _, id := range cand {
					combinedSet[id] = struct{}{}
				}
				if !rewriteCoalesceGroupSkipped(opts.coalesceSkipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(opts.BatchSize), opts.MaxCopiedBytes, combinedSet, coalesceSizes, liveByID) {
					acceptCand(cand)
					break
				}
				// Suppress this rejected mixed group's additions while keeping
				// the already-selected stale sources eligible (and try other
				// remaining peers if any exist).
				excludeSet := make(map[uint32]struct{}, len(cand))
				for _, id := range cand {
					excludeSet[id] = struct{}{}
				}
				next := make([]rewriteCoalesceCandidate, 0, len(remainingPool))
				for _, c := range remainingPool {
					if _, excluded := excludeSet[c.fileID]; excluded {
						continue
					}
					next = append(next, c)
				}
				remainingPool = next
				continue
			}
			var inPoolSelectedIDs []uint32
			if allowFullCoPack {
				for _, c := range remainingPool {
					if _, ok := selected[c.fileID]; ok {
						inPoolSelectedIDs = append(inPoolSelectedIDs, c.fileID)
					}
				}
			}
			origCand := append([]uint32(nil), cand...)
			var okCand []uint32
			if len(inPoolSelectedIDs) > 0 && len(inPoolSelectedIDs)+len(cand) >= rewriteCoalesceMinCount {
				combinedSet := make(map[uint32]struct{}, len(inPoolSelectedIDs)+len(cand))
				for _, id := range inPoolSelectedIDs {
					combinedSet[id] = struct{}{}
				}
				for _, id := range cand {
					combinedSet[id] = struct{}{}
				}
				if !rewriteCoalesceGroupSkipped(opts.coalesceSkipGroups, targetSegBytes, normalizeValueLogRewriteBatchSize(opts.BatchSize), opts.MaxCopiedBytes, combinedSet, coalesceSizes, liveByID) {
					okCand = cand
				}
			} else {
				okCand = checkCandWithShrink(cand)
			}
			if len(okCand) > 0 {
				acceptCand(okCand)
				if !allowFullCoPack {
					break
				}
				continue
			}
			rejectedCands = append(rejectedCands, origCand)
			excludeSet := make(map[uint32]struct{}, len(origCand))
			for _, id := range origCand {
				excludeSet[id] = struct{}{}
			}
			next := make([]rewriteCoalesceCandidate, 0, len(remainingPool)-len(origCand))
			for _, c := range remainingPool {
				if _, excluded := excludeSet[c.fileID]; excluded {
					continue
				}
				next = append(next, c)
			}
			remainingPool = next
		}
		// In CompactStorageFull co-packing, if 1 trailing small rewrite-lane
		// segment remains after >=1 co-packed group (or alongside >=2 selected
		// primary/stale segments) and fits within budgets, pack it too rather
		// than stranding a lone tail file.
		if allowFullCoPack && len(remainingPool) == 1 && (len(additions) >= rewriteCoalesceMinCount || len(selected) >= rewriteCoalesceMinCount) {
			tail := remainingPool[0]
			if _, already := selected[tail.fileID]; !already {
				remCopy := remainingCopyBudget(nil)
				tailCopy := coalesceCopyByID[tail.fileID]
				fitsSegs := maxSourceSegments <= 0 || len(selected) < maxSourceSegments
				fitsBytes := maxSourceBytes <= 0 || selectedBytes+tail.liveBytes <= maxSourceBytes
				fitsCopy := opts.MaxCopiedBytes <= 0 || (remCopy >= 0 && tailCopy <= remCopy)
				if fitsSegs && fitsBytes && fitsCopy {
					selected[tail.fileID] = struct{}{}
					selectedBytes += tail.liveBytes
					selectedCopyBytes += tailCopy
					additions = append(additions, tail.fileID)
				}
			}
		}
		// Phase 2: if no disjoint group remained (e.g. 3 candidates [A, B, C]
		// with MaxSourceSegments=2 and [A, B] cached), search bounded
		// overlapping combinations by excluding individual members of rejected
		// groups.
		if len(additions) == 0 && len(selected) == 0 && len(opts.coalesceSkipGroups) > 0 && len(rejectedCands) > 0 {
			const maxCoalesceAltAttempts = 16
			type poolEntry struct {
				pool     []rewriteCoalesceCandidate
				rejected []uint32
			}
			seenPools := make(map[string]struct{}, maxCoalesceAltAttempts)
			poolKey := func(pool []rewriteCoalesceCandidate) string {
				ids := make([]uint32, 0, len(pool))
				for _, c := range pool {
					ids = append(ids, c.fileID)
				}
				sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
				var b strings.Builder
				for i, id := range ids {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, "%d", id)
				}
				return b.String()
			}
			queue := make([]poolEntry, 0, maxCoalesceAltAttempts)
			enqueue := func(pool []rewriteCoalesceCandidate, rejected []uint32) {
				if len(pool) < rewriteCoalesceMinCount || len(rejected) == 0 || len(seenPools) >= maxCoalesceAltAttempts {
					return
				}
				for _, dropID := range rejected {
					if len(seenPools) >= maxCoalesceAltAttempts {
						return
					}
					next := make([]rewriteCoalesceCandidate, 0, len(pool)-1)
					for _, c := range pool {
						if c.fileID == dropID {
							continue
						}
						next = append(next, c)
					}
					if len(next) < rewriteCoalesceMinCount {
						continue
					}
					k := poolKey(next)
					if _, dup := seenPools[k]; dup {
						continue
					}
					seenPools[k] = struct{}{}
					queue = append(queue, poolEntry{pool: next})
				}
			}
			enqueue(coalescePool, rejectedCands[0])
			for qi := 0; qi < len(queue) && len(additions) == 0; qi++ {
				entry := queue[qi]
				cand := selectRewriteCoalesceAdditions(entry.pool, selected, selectedBytes, maxSourceSegments, maxSourceBytes, opts.MaxCopiedBytes, targetSegBytes)
				if len(cand) == 0 {
					continue
				}
				origCand := append([]uint32(nil), cand...)
				if okCand := checkCandWithShrink(cand); len(okCand) > 0 {
					additions = okCand
					coalesceGroupsAdded = 1
					break
				}
				enqueue(entry.pool, origCand)
			}
		}
		if len(additions) > 0 {
			// Mark CoalesceOnly / CoalescePeer for standalone single-group
			// coalescing (and incremental mixed stale+coalesce pairs) so
			// non-reducible compressed groups abort and cache cleanly, while
			// multi-group or co-packed CompactStorageFull runs stream swaps in
			// bounded batches without hitting the 65k deferred swap cap.
			markDeferredCoalesce := !allowFullCoPack || (!selectedHasNonCoalescePool && coalesceGroupsAdded <= 1 && selectedBytes <= targetSegBytes)
			for _, id := range additions {
				selected[id] = struct{}{}
				if markDeferredCoalesce {
					if stats.coalesceOnlyIDs == nil {
						stats.coalesceOnlyIDs = make(map[uint32]struct{})
					}
					stats.coalesceOnlyIDs[id] = struct{}{}
				}
			}
			if markDeferredCoalesce {
				for _, c := range coalescePool {
					if _, ok := selected[c.fileID]; !ok {
						continue
					}
					if stats.coalescePeerIDs == nil {
						stats.coalescePeerIDs = make(map[uint32]struct{})
					}
					stats.coalescePeerIDs[c.fileID] = struct{}{}
				}
			}
		}
	}
	return selected, stats, nil
}

// SelectStaleActiveValueLogIDs returns active value_vlog file IDs among
// inUsePaths that are non-empty and either 100% dead (0 live bytes) or satisfy
// CompactStorage's stale-segment evacuation thresholds, allowing CompactStorageFull
// to selectively rotate only stale active lanes while leaving 0%-stale
// underfilled active hot lanes open under BeginValueLogWriterFence.
func (db *DB) SelectStaleActiveValueLogIDs(ctx context.Context, opts CompactStorageOptions, inUsePaths []string) ([]uint32, error) {
	if db == nil || db.valueLogManager == nil || len(inUsePaths) == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cleanValueDir := filepath.Clean(ValueLogDirPath(db.dir))
	nonEmptyInUse := make(map[string]int64, len(inUsePaths))
	for _, p := range inUsePaths {
		if p == "" {
			continue
		}
		clean := filepath.Clean(p)
		if filepath.Dir(clean) != cleanValueDir {
			continue
		}
		info, err := os.Stat(clean)
		if err != nil || info.Size() <= 0 {
			continue
		}
		nonEmptyInUse[clean] = info.Size()
	}
	if len(nonEmptyInUse) == 0 {
		return nil, nil
	}
	if err := db.publishValueLogSetNoRefresh(); err != nil {
		return nil, err
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	needRefresh := set == nil
	if !needRefresh {
		knownPaths := make(map[string]struct{}, len(set.Files))
		for _, f := range set.Files {
			if f != nil && f.Path != "" {
				knownPaths[filepath.Clean(f.Path)] = struct{}{}
			}
		}
		for p := range nonEmptyInUse {
			if _, ok := knownPaths[p]; !ok {
				needRefresh = true
				break
			}
		}
	}
	if needRefresh {
		if set != nil {
			_ = db.valueLogManager.Release(set)
		}
		if err := db.RefreshValueLogSet(); err != nil {
			return nil, err
		}
		set = db.valueLogManager.CurrentSetNoRefresh()
	}
	if set == nil {
		return nil, nil
	}
	activeSizesByID := make(map[uint32]int64, len(nonEmptyInUse))
	for id, f := range db.valueOnlyValueLogFiles(set.Files) {
		if f == nil || f.IsRemote() || f.Path == "" {
			continue
		}
		if sz, ok := nonEmptyInUse[filepath.Clean(f.Path)]; ok && sz > 0 {
			activeSizesByID[id] = sz
		}
	}
	_ = db.valueLogManager.Release(set)
	if len(activeSizesByID) == 0 {
		return nil, nil
	}

	normOpts := normalizeCompactStorageOptions(opts)
	protectedRootIDs, protectedSystemRootIDs := db.compactStorageLeafGenerationProtectedRootIDPair(normOpts)
	liveByID, _, err := db.estimateValueLogLiveAndCopyBytesBySegmentWithProtected(ctx, protectedRootIDs, protectedSystemRootIDs)
	if err != nil {
		return nil, err
	}
	planOpts := compactStorageRewritePlanOptions(normOpts, nil)
	minRatio := normalizeStaleRatio(planOpts.MinSegmentStaleRatio)
	minStaleBytes := planOpts.MinSegmentStaleBytes
	minStaleBytesCapRatio := normalizeStaleRatio(planOpts.MinSegmentStaleBytesCapRatio)

	var out []uint32
	for id, size := range activeSizesByID {
		live := liveByID[id]
		if live < 0 {
			live = 0
		}
		if live > size {
			live = size
		}
		stale := size - live
		if stale <= 0 {
			continue
		}
		if live == 0 {
			out = append(out, id)
			continue
		}
		staleRatio := float64(stale) / float64(size)
		if minRatio > 0 && staleRatio < minRatio {
			continue
		}
		effMinBytes := minStaleBytes
		if minStaleBytesCapRatio > 0 {
			capBytes := int64(math.Ceil(float64(size) * minStaleBytesCapRatio))
			if capBytes < 1 {
				capBytes = 1
			}
			if effMinBytes > capBytes {
				effMinBytes = capBytes
			}
		}
		if effMinBytes > 0 && stale < effMinBytes {
			continue
		}
		out = append(out, id)
	}
	if len(out) > 1 {
		slices.Sort(out)
	}
	return out, nil
}

// ValueLogRewriteOnline rewrites pointer-backed values in bounded commit
// batches, then atomically swaps keys to rewritten pointers.
func (db *DB) ValueLogRewriteOnline(ctx context.Context, opts ValueLogRewriteOnlineOptions) (stats ValueLogRewriteStats, err error) {
	return db.valueLogRewriteOnline(ctx, opts, true)
}

func zstdPolicyLevelFromEncoder(lvl zstd.EncoderLevel) compresspolicy.ZSTDLevelHint {
	switch lvl {
	case zstd.SpeedBestCompression:
		return compresspolicy.ZSTDLevelBest
	case zstd.SpeedBetterCompression:
		return compresspolicy.ZSTDLevelBetter
	case zstd.SpeedDefault:
		return compresspolicy.ZSTDLevelDefault
	default:
		return compresspolicy.ZSTDLevelFastest
	}
}

func effectivePromotionOutcome(
	dec compresspolicy.PromotionDecision,
	baseBlockEnabled bool,
	baseBlockCodec valuelog.BlockCodec,
	baseBlockZSTDLevel zstd.EncoderLevel,
) (action compresspolicy.PromotionAction, enabled bool, codec valuelog.BlockCodec, zstdLevel compresspolicy.ZSTDLevelHint) {
	action = dec.Action
	switch dec.Action {
	case compresspolicy.PromotionEmitRaw:
		return action, false, valuelog.BlockCodecNone, compresspolicy.ZSTDLevelFastest
	case compresspolicy.PromotionKeepMinLZ:
		return action, true, valuelog.BlockCodecMinLZ, compresspolicy.ZSTDLevelFastest
	case compresspolicy.PromotionUpgrade:
		lvl := zstdEncoderLevelFromPolicy(dec.TargetZSTDLevel)
		if !compresspolicy.IsZSTDCodec(dec.TargetCodec) {
			lvl = zstd.SpeedFastest
		}
		return action, true, dec.TargetCodec, zstdPolicyLevelFromEncoder(lvl)
	default:
		// Match the copy loop's codec selection for PromotionKeepCurrent.
		c := dec.TargetCodec
		if c == valuelog.BlockCodecNone {
			c = baseBlockCodec
		}
		lvl := baseBlockZSTDLevel
		if !compresspolicy.IsZSTDCodec(c) {
			lvl = zstd.SpeedFastest
		}
		return action, baseBlockEnabled && c != valuelog.BlockCodecNone, c, zstdPolicyLevelFromEncoder(lvl)
	}
}

func onlineRewriteDecisionSkipAndWinner(
	rewriteDec compresspolicy.Decision,
	sourcePromoByFile map[uint32]compresspolicy.PromotionDecision,
	sourcePromo compresspolicy.PromotionDecision,
	sourcePromoProbed bool,
	baseBlockEnabled bool,
	baseBlockCodec valuelog.BlockCodec,
	baseBlockZSTDLevel zstd.EncoderLevel,
) (skipOverride string, winnerEnabled bool, winnerCodec valuelog.BlockCodec, winnerLevel compresspolicy.ZSTDLevelHint) {
	winnerEnabled = baseBlockEnabled
	winnerCodec = baseBlockCodec
	winnerLevel = zstdPolicyLevelFromEncoder(baseBlockZSTDLevel)
	if sourcePromoProbed {
		_, winnerEnabled, winnerCodec, winnerLevel = effectivePromotionOutcome(sourcePromo, baseBlockEnabled, baseBlockCodec, baseBlockZSTDLevel)
	}
	if !rewriteDec.Enabled {
		return "policy_disabled", winnerEnabled, winnerCodec, winnerLevel
	}
	if len(sourcePromoByFile) > 1 {
		type outcomeKey struct {
			action  compresspolicy.PromotionAction
			enabled bool
			codec   valuelog.BlockCodec
			level   compresspolicy.ZSTDLevelHint
		}
		var first outcomeKey
		firstSet := false
		for _, dec := range sourcePromoByFile {
			a, en, c, lvl := effectivePromotionOutcome(dec, baseBlockEnabled, baseBlockCodec, baseBlockZSTDLevel)
			cur := outcomeKey{action: a, enabled: en, codec: c, level: lvl}
			if !firstSet {
				first = cur
				firstSet = true
				continue
			}
			if cur != first {
				return "heterogeneous_sources", winnerEnabled, winnerCodec, winnerLevel
			}
		}
	}
	return "", winnerEnabled, winnerCodec, winnerLevel
}

func buildOnlineRewriteCounters(
	intent compresspolicy.Intent,
	dec compresspolicy.Decision,
	promo compresspolicy.PromotionDecision,
	probed bool,
	blockEnabled bool,
	blockCodec valuelog.BlockCodec,
	zstdLevel compresspolicy.ZSTDLevelHint,
	skipOverride string,
) compresspolicy.BoundedDecisionCounters {
	effIntent := "value_vlog:balanced"
	switch rewriteCompetitionObjective(intent) {
	case compresspolicy.ObjectiveNetBytesCold:
		effIntent = "value_vlog:net_bytes_cold"
	case compresspolicy.ObjectiveThroughputHot:
		effIntent = "value_vlog:throughput_hot"
	}
	winner := "raw"
	if dec.Enabled && blockEnabled && blockCodec != valuelog.BlockCodecNone {
		winner = compresspolicy.CandidateID{Codec: blockCodec, ZSTDLevel: zstdLevel}.Name()
	}
	skip := skipOverride
	if skip == "" {
		switch {
		case !dec.Enabled:
			skip = "policy_disabled"
		case !probed:
			skip = "unprobed_default"
		case promo.SkipReason != compresspolicy.PromotionSkipNone:
			skip = promo.SkipReason.String()
		default:
			skip = "none"
		}
	}
	return compresspolicy.BoundedDecisionCounters{
		RequestedIntent: intent.Goal.String(),
		EffectiveIntent: effIntent,
		WinnerCodec:     winner,
		SkipReason:      skip,
		HoldoffActive:   promo.Incompressible,
	}
}

// ValueLogRewriteOnlineForPrivateCOW runs only the maintained equivalent pointer
// rewrite under the cache's original maintenance fence. The owner is borrowed;
// it grants no authority to application callbacks or other physical publishers.
func (db *DB) ValueLogRewriteOnlineForPrivateCOW(owner *transactionowner.Owner, ctx context.Context, opts ValueLogRewriteOnlineOptions) (ValueLogRewriteStats, error) {
	if db == nil || owner == nil || owner != db.privateCOWOwner {
		return ValueLogRewriteStats{}, ErrNativeSemanticUnsupported
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return ValueLogRewriteStats{}, err
	}
	// Before activation the original unowned-operation counter prevents activation
	// from crossing this entire operation, including its inter-batch gaps.
	tracked := false
	if !db.nativeSemanticActive.Load() {
		var err error
		tracked, err = db.beginSemanticBackendOperation(nil, false)
		if err != nil {
			return ValueLogRewriteStats{}, err
		}
	}
	defer db.endSemanticBackendOperation(tracked)
	return db.valueLogRewriteOnlineWithOwner(ctx, opts, true, owner)
}

func (db *DB) valueLogRewriteOnline(ctx context.Context, opts ValueLogRewriteOnlineOptions, lockMaintenance bool) (ValueLogRewriteStats, error) {
	return db.valueLogRewriteOnlineWithOwner(ctx, opts, lockMaintenance, nil)
}

func (db *DB) populateNoSourceOnlineRewriteCounters(opts ValueLogRewriteOnlineOptions, stats *ValueLogRewriteStats) {
	nopTier := effectiveRewriteTier(opts.compressionTier)
	nopIntent := db.compressPolicyIntent(nopTier)
	nopDec := compresspolicy.Resolve(nopIntent, compresspolicy.StreamObservation{})
	skip := "no_source_segments"
	if !nopDec.Enabled {
		skip = "policy_disabled"
	}
	stats.CompressionCounters = buildOnlineRewriteCounters(nopIntent, nopDec, compresspolicy.PromotionDecision{}, false, false, valuelog.BlockCodecNone, compresspolicy.ZSTDLevelFastest, skip)
}

func mergeUniqueUint32s(a, b []uint32) []uint32 {
	if len(b) == 0 {
		return a
	}
	if len(a) == 0 {
		return append([]uint32(nil), b...)
	}
	seen := make(map[uint32]struct{}, len(a)+len(b))
	out := make([]uint32, 0, len(a)+len(b))
	for _, id := range a {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	for _, id := range b {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}

func resetUnpublishedRewriteCopyStats(stats *ValueLogRewriteStats) {
	discarded := stats.SourceBytesProcessed
	if discarded <= 0 && stats.ValueBytesCopied > 0 {
		discarded = stats.ValueBytesCopied
	}
	stats.DiscardedValueBytesCopied += discarded
	stats.RecordsCopied = 0
	stats.ValueRecordsCopied = 0
	stats.ValueBytesCopied = 0
	stats.SourceBytesProcessed = 0
	stats.SegmentsAfter = stats.SegmentsBefore
	stats.BytesAfter = stats.BytesBefore
}

func mergeValueLogRewriteFollowUpStats(dst *ValueLogRewriteStats, src ValueLogRewriteStats) {
	mergeValueLogRewriteFollowUpStatsWithSizes(dst, src, nil, nil)
}

func mergeValueLogRewriteFollowUpStatsWithSizes(dst *ValueLogRewriteStats, src ValueLogRewriteStats, dstSizes, srcSizes map[uint32]int64) {
	if src.SegmentCountReductionAborted {
		dst.SegmentCountReductionAborted = true
	}
	dst.DiscardedValueBytesCopied += src.DiscardedValueBytesCopied
	dst.SourceSegmentsRetainedRecoverableRootStale += src.SourceSegmentsRetainedRecoverableRootStale
	dst.SourceBytesRetainedRecoverableRootStale += src.SourceBytesRetainedRecoverableRootStale
	if src.LeafGenerationCleanupRetainedRecoverableRootStale {
		dst.LeafGenerationCleanupRetainedRecoverableRootStale = true
	}
	if src.SourceSegmentsRequested == 0 && src.RecordsCopied == 0 {
		return
	}
	if src.SegmentsAfter > 0 || src.BytesAfter > 0 {
		dst.SegmentsAfter = src.SegmentsAfter
		dst.BytesAfter = src.BytesAfter
	}
	dstHasUntrackedCopies := dst.RecordsCopied > 0 && dst.SourceBytesProcessed == 0
	srcHasUntrackedCopies := src.RecordsCopied > 0 && src.SourceBytesProcessed == 0
	dst.RecordsCopied += src.RecordsCopied
	dst.ValueRecordsCopied += src.ValueRecordsCopied
	dst.ValueBytesCopied += src.ValueBytesCopied
	if dstHasUntrackedCopies || srcHasUntrackedCopies {
		dst.SourceBytesProcessed = 0
	} else {
		dst.SourceBytesProcessed += src.SourceBytesProcessed
	}

	hasIDLists := len(dst.SourceFileIDsStillReferenced) > 0 || len(dst.SourceFileIDsUnreferenced) > 0 ||
		len(src.SourceFileIDsStillReferenced) > 0 || len(src.SourceFileIDsUnreferenced) > 0
	stillRefSet := make(map[uint32]struct{}, len(dst.SourceFileIDsStillReferenced)+len(src.SourceFileIDsStillReferenced))
	unrefSet := make(map[uint32]struct{}, len(dst.SourceFileIDsUnreferenced)+len(src.SourceFileIDsUnreferenced))
	for _, id := range dst.SourceFileIDsStillReferenced {
		if id != 0 {
			stillRefSet[id] = struct{}{}
		}
	}
	for _, id := range dst.SourceFileIDsUnreferenced {
		if id != 0 {
			unrefSet[id] = struct{}{}
			delete(stillRefSet, id)
		}
	}
	// The follow-up pass observes the later snapshot, so its reference status
	// wins for any overlapping source file ID.
	for _, id := range src.SourceFileIDsStillReferenced {
		if id != 0 {
			stillRefSet[id] = struct{}{}
			delete(unrefSet, id)
		}
	}
	for _, id := range src.SourceFileIDsUnreferenced {
		if id != 0 {
			unrefSet[id] = struct{}{}
			delete(stillRefSet, id)
		}
	}
	if len(dstSizes) > 0 || len(srcSizes) > 0 {
		allSizes := make(map[uint32]int64, len(dstSizes)+len(srcSizes))
		for id, sz := range dstSizes {
			if id == 0 {
				continue
			}
			if sz < 0 {
				sz = 0
			}
			allSizes[id] = sz
		}
		for id, sz := range srcSizes {
			if id == 0 {
				continue
			}
			if sz < 0 {
				sz = 0
			}
			allSizes[id] = sz
		}
		// Any requested source ID not reported as unreferenced (for example,
		// sources from an aborted follow-up pass that returned before scanning
		// post-publish references) remains referenced.
		for id := range allSizes {
			if _, isUnref := unrefSet[id]; !isUnref {
				stillRefSet[id] = struct{}{}
				hasIDLists = true
			}
		}
		if hasIDLists {
			dst.SourceFileIDsStillReferenced = dst.SourceFileIDsStillReferenced[:0]
			for id := range stillRefSet {
				dst.SourceFileIDsStillReferenced = append(dst.SourceFileIDsStillReferenced, id)
			}
			sort.Slice(dst.SourceFileIDsStillReferenced, func(i, j int) bool {
				return dst.SourceFileIDsStillReferenced[i] < dst.SourceFileIDsStillReferenced[j]
			})
			dst.SourceFileIDsUnreferenced = dst.SourceFileIDsUnreferenced[:0]
			for id := range unrefSet {
				dst.SourceFileIDsUnreferenced = append(dst.SourceFileIDsUnreferenced, id)
			}
			sort.Slice(dst.SourceFileIDsUnreferenced, func(i, j int) bool {
				return dst.SourceFileIDsUnreferenced[i] < dst.SourceFileIDsUnreferenced[j]
			})
		}
		var reqBytes, stillRefBytes, unrefBytes int64
		for _, sz := range allSizes {
			reqBytes += sz
		}
		for id := range stillRefSet {
			stillRefBytes += allSizes[id]
		}
		for id := range unrefSet {
			unrefBytes += allSizes[id]
		}
		dst.SourceSegmentsRequested = len(allSizes)
		dst.SourceBytesRequested = reqBytes
		dst.SourceSegmentsStillReferenced = len(stillRefSet)
		dst.SourceBytesStillReferenced = stillRefBytes
		dst.SourceSegmentsUnreferenced = len(unrefSet)
		dst.SourceBytesUnreferenced = unrefBytes
		return
	}
	if hasIDLists {
		dst.SourceFileIDsStillReferenced = dst.SourceFileIDsStillReferenced[:0]
		for id := range stillRefSet {
			dst.SourceFileIDsStillReferenced = append(dst.SourceFileIDsStillReferenced, id)
		}
		sort.Slice(dst.SourceFileIDsStillReferenced, func(i, j int) bool {
			return dst.SourceFileIDsStillReferenced[i] < dst.SourceFileIDsStillReferenced[j]
		})
		dst.SourceFileIDsUnreferenced = dst.SourceFileIDsUnreferenced[:0]
		for id := range unrefSet {
			dst.SourceFileIDsUnreferenced = append(dst.SourceFileIDsUnreferenced, id)
		}
		sort.Slice(dst.SourceFileIDsUnreferenced, func(i, j int) bool {
			return dst.SourceFileIDsUnreferenced[i] < dst.SourceFileIDsUnreferenced[j]
		})
		dst.SourceSegmentsStillReferenced = len(stillRefSet)
		dst.SourceSegmentsUnreferenced = len(unrefSet)
		dst.SourceSegmentsRequested = len(stillRefSet) + len(unrefSet)
	} else {
		dst.SourceSegmentsRequested += src.SourceSegmentsRequested
		dst.SourceSegmentsStillReferenced += src.SourceSegmentsStillReferenced
		dst.SourceSegmentsUnreferenced += src.SourceSegmentsUnreferenced
	}
	dst.SourceBytesRequested += src.SourceBytesRequested
	dst.SourceBytesStillReferenced += src.SourceBytesStillReferenced
	dst.SourceBytesUnreferenced += src.SourceBytesUnreferenced
}

func (db *DB) valueLogRewriteOnlineWithOwner(ctx context.Context, opts ValueLogRewriteOnlineOptions, lockMaintenance bool, owner *transactionowner.Owner) (stats ValueLogRewriteStats, err error) {
	var runFollowUpCoalesce bool
	var firstPassSelectedLiveBytes int64
	var retryStaleOnlyWithoutCoalesce bool
	var firstPassSourceSizes map[uint32]int64
	var followUpSourceSizes map[uint32]int64
	allowFollowUp := !opts.coalesceOnlyPass &&
		!opts.RequireSegmentCountReduction &&
		!opts.RequireMultipleContributingSources &&
		len(opts.RequiredContributingPeerIDs) == 0
	if allowFollowUp {
		opts.runFollowUpCoalesce = &runFollowUpCoalesce
		opts.firstPassSelectedLiveBytes = &firstPassSelectedLiveBytes
		opts.retryStaleOnlyWithoutCoalesce = &retryStaleOnlyWithoutCoalesce
		opts.capturedSourceSizes = &firstPassSourceSizes
	}
	stats, err = db.valueLogRewriteOnlineOnceWithOwner(ctx, opts, lockMaintenance, owner)
	if err != nil {
		return stats, err
	}
	if retryStaleOnlyWithoutCoalesce && allowFollowUp {
		runValueLogRewriteBeforeStaleOnlyRetryHook()
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
		}
		discarded := stats.DiscardedValueBytesCopied
		staleOnlyOpts := opts
		if staleOnlyOpts.MaxCopiedBytes > 0 {
			rem := staleOnlyOpts.MaxCopiedBytes - discarded
			if rem <= 0 {
				stats.SegmentCountReductionAborted = true
				return stats, nil
			}
			staleOnlyOpts.MaxCopiedBytes = rem
			staleOnlyOpts.strictFirstRecordCopyBudget = true
		}
		staleOnlyOpts.AllowSmallRewriteLaneCoalesce = false
		staleOnlyOpts.disableSmallRewriteLaneCoalesce = true
		if staleOnlyOpts.MinSegmentStaleBytes <= 0 && staleOnlyOpts.MinSegmentStaleRatio <= 0 {
			staleOnlyOpts.MinSegmentStaleBytes = 1
		}
		staleOnlyOpts.precomputedAudit = nil
		staleOnlyOpts.runFollowUpCoalesce = nil
		staleOnlyOpts.firstPassSelectedLiveBytes = nil
		staleOnlyOpts.retryStaleOnlyWithoutCoalesce = nil
		retryStats, retryErr := db.valueLogRewriteOnlineOnceWithOwner(ctx, staleOnlyOpts, lockMaintenance, owner)
		retryStats.DiscardedValueBytesCopied += discarded
		return retryStats, retryErr
	}
	if stats.SegmentCountReductionAborted || !runFollowUpCoalesce || !allowFollowUp || (ctx != nil && ctx.Err() != nil) {
		return stats, nil
	}
	followUp := opts
	followUp.coalesceOnlyPass = true
	followUp.runFollowUpCoalesce = nil
	followUp.firstPassSelectedLiveBytes = nil
	followUp.RotateActiveSegments = false
	followUp.precomputedAudit = nil
	followUp.capturedSourceSizes = &followUpSourceSizes
	if opts.MaxSourceSegments > 0 {
		rem := opts.MaxSourceSegments - stats.SourceSegmentsRequested
		if rem < rewriteCoalesceMinCount {
			return stats, nil
		}
		followUp.MaxSourceSegments = rem
	}
	if opts.MaxSourceBytes > 0 {
		rem := opts.MaxSourceBytes - firstPassSelectedLiveBytes
		if rem <= 0 {
			return stats, nil
		}
		followUp.MaxSourceBytes = rem
	}
	if opts.MaxCopiedBytes > 0 {
		rem := opts.MaxCopiedBytes - stats.SourceBytesProcessed
		if rem <= 0 {
			return stats, nil
		}
		followUp.MaxCopiedBytes = rem
	}
	if !db.HasSmallRewriteLaneCoalesceCandidates(followUp) {
		return stats, nil
	}
	stats2, err2 := db.valueLogRewriteOnlineOnceWithOwner(ctx, followUp, lockMaintenance, owner)
	mergeValueLogRewriteFollowUpStatsWithSizes(&stats, stats2, firstPassSourceSizes, followUpSourceSizes)
	if err2 != nil {
		return stats, err2
	}
	return stats, nil
}

func (db *DB) valueLogRewriteOnlineOnceWithOwner(ctx context.Context, opts ValueLogRewriteOnlineOptions, lockMaintenance bool, owner *transactionowner.Owner) (stats ValueLogRewriteStats, err error) {
	if db == nil {
		return stats, fmt.Errorf("missing db")
	}
	if db.readOnly {
		return stats, ErrReadOnly
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if owner != nil && owner != db.privateCOWOwner {
		return stats, ErrNativeSemanticUnsupported
	}
	tracked, admissionErr := db.beginSemanticBackendOperation(owner, false)
	if admissionErr != nil {
		return stats, admissionErr
	}
	defer db.endSemanticBackendOperation(tracked)
	if err := db.commandWALPoisonedError(); err != nil {
		return stats, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if lockMaintenance {
		if hook := db.testStorageMaintenanceBeforeLockHook; hook != nil {
			hook("value-log-rewrite")
		}
	}
	if lockMaintenance {
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return stats, err
		}
		defer db.maintenanceMu.Unlock()
	}
	if owner != nil && owner != db.privateCOWOwner {
		return stats, ErrNativeSemanticUnsupported
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if opts.RequireSegmentCountReduction && hasExplicitRewriteChunks(opts) {
		return stats, errors.New("value-log rewrite: RequireSegmentCountReduction is unsupported with explicit SourceChunks")
	}
	if db.valueLogManager == nil {
		return stats, fmt.Errorf("value log manager unavailable")
	}
	if hook := db.testStorageMaintenanceAfterLockHook; hook != nil {
		if err := hook("value-log-rewrite"); err != nil {
			return stats, err
		}
	}
	if db.indexOuterLeavesInValueLog {
		if err := db.drainAllTwigDeltasLocked(ctx); err != nil {
			return stats, err
		}
	}
	if opts.ReserveRIDs == nil {
		// A live appender may have advanced the RID namespace beyond what a disk
		// scan can observe (for example, command-WAL native-root writes). Share its
		// allocator so online rewrite cannot create duplicate value-log RIDs.
		if reserver := db.currentValueLogRIDReserver(); reserver != nil {
			opts.ReserveRIDs = reserver.ReserveRIDs
		}
	}
	if err := db.publishValueLogSetNoRefresh(); err != nil {
		return stats, err
	}

	// Prefer no-refresh snapshots to avoid repeated filesystem scans on the hot
	// path. Fall back to a refresh if the manager has not yet discovered any
	// segments (or if another process created segments on disk).
	set := db.valueLogManager.CurrentSetNoRefresh()
	releaseSet := func() {
		if set != nil {
			_ = db.valueLogManager.Release(set)
			set = nil
		}
	}
	if set == nil || len(set.Files) == 0 {
		releaseSet()
		if err := db.valueLogManager.Refresh(); err != nil {
			return stats, err
		}
		set = db.valueLogManager.CurrentSetNoRefresh()
	}
	if set == nil || len(set.Files) == 0 {
		db.populateNoSourceOnlineRewriteCounters(opts, &stats)
		releaseSet()
		return stats, nil
	}
	files := db.valueOnlyValueLogFiles(set.Files)
	var (
		remoteSegs  int
		remoteBytes int64
		remoteFiles map[uint32]*valuelog.File
	)
	if opts.AllowRemoteRehydration {
		for id, f := range files {
			if f != nil && f.IsRemote() {
				if remoteFiles == nil {
					remoteFiles = make(map[uint32]*valuelog.File)
				}
				remoteFiles[id] = f
			}
		}
	} else {
		var localFiles map[uint32]*valuelog.File
		localFiles, remoteSegs, remoteBytes = splitLocalAndRemoteValueLogFiles(files)
		stats.RemoteImmutableSkippedSegments = remoteSegs
		stats.RemoteImmutableSkippedBytes = remoteBytes
		files = localFiles
	}
	if len(files) == 0 {
		db.populateNoSourceOnlineRewriteCounters(opts, &stats)
		releaseSet()
		return stats, nil
	}
	oldValueIDs := make(map[uint32]struct{}, len(files))
	var beforeFileSizes map[uint32]int64
	if opts.precomputedAudit != nil {
		beforeFileSizes = make(map[uint32]int64, len(files))
	}
	for id := range files {
		oldValueIDs[id] = struct{}{}
		stats.SegmentsBefore++
		var sz int64
		if beforeFileSizes != nil {
			sz = fileSize(files[id])
			beforeFileSizes[id] = sz
		} else {
			sz = fileSize(files[id])
		}
		stats.BytesBefore += sz
	}
	var (
		sourceIDs                              map[uint32]struct{}
		sourceChunkSet                         map[valueLogChunkKey]ValueLogRewritePlanChunk
		sourceChunkBytes                       int64
		singleSourceID                         uint32
		restrictSource                         bool
		restrictSingleID                       bool
		precomputedAuditUsed                   bool
		isCoalesceOnlyPlan                     bool
		autoRequireMultipleContributingSources bool
		autoRequiredContributingPeerIDs        map[uint32]struct{}
		coalesceOnlySourceIDs                  map[uint32]struct{}
		sourceSegmentCount                     int
		sourceSegmentBytes                     map[uint32]int64
		sourceLiveByID                         map[uint32]int64
	)
	if hasExplicitRewriteChunks(opts) {
		sourceChunkBytes = normalizeValueLogRewriteChunkBytes(opts.SourceChunkBytes)
		sourceChunkSet, sourceIDs, stats.SourceBytesRequested = buildExplicitRewriteSourceChunkSet(opts.SourceChunks, files, sourceChunkBytes)
		restrictSource = true
		sourceSegmentCount = len(sourceIDs)
		stats.SourceSegmentsRequested = sourceSegmentCount
		stats.SourceChunksRequested = len(sourceChunkSet)
		sourceSegmentBytes = make(map[uint32]int64, len(sourceIDs))
		for id := range sourceIDs {
			sourceSegmentBytes[id] = fileSize(files[id])
		}
	} else if hasOnlyExplicitRewriteSources(opts) {
		if id, ok := selectSingleExplicitRewriteSourceID(opts.SourceFileIDs, files); ok {
			singleSourceID = id
			restrictSingleID = true
			sourceSegmentBytes = map[uint32]int64{
				id: fileSize(files[id]),
			}
		} else {
			sourceIDs = selectExplicitRewriteSourceIDs(opts.SourceFileIDs, files)
			sourceSegmentBytes = make(map[uint32]int64, len(sourceIDs))
			for id := range sourceIDs {
				sourceSegmentBytes[id] = fileSize(files[id])
			}
		}
		restrictSource = true
		if restrictSingleID {
			sourceSegmentCount = 1
		} else {
			sourceSegmentCount = len(sourceIDs)
		}
		stats.SourceSegmentsRequested = sourceSegmentCount
	} else if precomputed := opts.precomputedAudit; precomputed != nil &&
		!opts.AllowRemoteRehydration &&
		len(opts.SourceFileIDs) == 0 &&
		db.precomputedValueLogRewriteAuditMatches(precomputed, set, opts.ProtectedPaths, beforeFileSizes) &&
		valueLogIDSetsEqual(precomputed.activeIDs, currentValueLogIDs(&valuelog.Set{Files: files})) {
		precomputedAuditUsed = true
		isCoalesceOnlyPlan = precomputed.coalesceOnly
		if !isCoalesceOnlyPlan && len(precomputed.coalescePeerIDs) > 0 {
			autoRequiredContributingPeerIDs = make(map[uint32]struct{}, len(precomputed.coalescePeerIDs))
			for _, id := range precomputed.coalescePeerIDs {
				if id != 0 {
					autoRequiredContributingPeerIDs[id] = struct{}{}
				}
			}
			if len(autoRequiredContributingPeerIDs) > 0 {
				autoRequireMultipleContributingSources = true
				if len(precomputed.coalesceOnlyIDs) > 0 {
					coalesceOnlySourceIDs = make(map[uint32]struct{}, len(precomputed.coalesceOnlyIDs))
					for _, id := range precomputed.coalesceOnlyIDs {
						if id != 0 {
							coalesceOnlySourceIDs[id] = struct{}{}
						}
					}
				}
			} else {
				autoRequiredContributingPeerIDs = nil
			}
		}
		sourceLiveByID = precomputed.liveBytesBySegment
		if precomputed.skippedCoalesceForUnrelatedStale && opts.runFollowUpCoalesce != nil {
			*opts.runFollowUpCoalesce = true
		}
		if opts.firstPassSelectedLiveBytes != nil {
			*opts.firstPassSelectedLiveBytes = precomputed.selectedLiveBytes
		}
		if id, ok := selectSingleExplicitRewriteSourceID(precomputed.sourceFileIDs, files); ok {
			singleSourceID = id
			restrictSingleID = true
			sourceSegmentBytes = map[uint32]int64{
				id: beforeFileSizes[id],
			}
		} else {
			sourceIDs = selectExplicitRewriteSourceIDs(precomputed.sourceFileIDs, files)
			sourceSegmentBytes = make(map[uint32]int64, len(sourceIDs))
			for id := range sourceIDs {
				sourceSegmentBytes[id] = beforeFileSizes[id]
			}
		}
		restrictSource = true
		if restrictSingleID {
			sourceSegmentCount = 1
		} else {
			sourceSegmentCount = len(sourceIDs)
		}
		stats.SourceSegmentsRequested = sourceSegmentCount
	} else if hasRewriteSourceSelection(opts) {
		active := currentValueLogIDs(&valuelog.Set{Files: files})
		var liveByID map[uint32]int64
		var liveCopyByID map[uint32]int64
		if rewritePlanNeedsLiveEstimate(opts) {
			liveByID, liveCopyByID, err = db.estimateValueLogLiveAndCopyBytesBySegmentWithProtected(
				ctx,
				db.valueLogRewriteLeafGenerationProtectedRootIDs(opts),
				db.valueLogRewriteLeafGenerationProtectedSystemRootIDs(opts),
			)
			if err != nil {
				releaseSet()
				return stats, err
			}
			sourceLiveByID = liveByID
		}
		if opts.promotionIntent == nil {
			intent := db.compressPolicyIntent(effectiveRewriteTier(opts.compressionTier))
			opts.promotionIntent = &intent
		}
		opts.reservedRewriteLanes = db.valueLogManager.ReservedRewriteLanes()
		opts.coalesceWritableFileIDs = db.currentWritableFileIDSet()
		opts.coalesceTargetSegmentBytes = db.effectiveValueLogRewriteMaxSegmentBytes(opts)
		opts.coalesceSkipGroups, opts.coalesceSaturated = db.snapshotRewriteCoalesceSkipState()
		opts.coalesceCopyBytesByID = liveCopyByID
		var selStats rewriteSourceSelectionStats
		sourceIDs, selStats, err = selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx, opts, files, active, liveByID, db.valueLogRewriteTargetCodecIsZSTDForTier(opts.compressionTier), beforeFileSizes)
		if err != nil {
			releaseSet()
			return stats, err
		}
		if len(sourceIDs) >= 2 && len(selStats.coalesceOnlyIDs) == len(sourceIDs) {
			isCoalesceOnlyPlan = true
		} else if len(selStats.coalesceOnlyIDs) > 0 && len(selStats.coalescePeerIDs) > 0 {
			autoRequiredContributingPeerIDs = make(map[uint32]struct{}, len(selStats.coalescePeerIDs))
			for id := range selStats.coalescePeerIDs {
				if id != 0 {
					autoRequiredContributingPeerIDs[id] = struct{}{}
				}
			}
			if len(autoRequiredContributingPeerIDs) > 0 {
				autoRequireMultipleContributingSources = true
				coalesceOnlySourceIDs = make(map[uint32]struct{}, len(selStats.coalesceOnlyIDs))
				for id := range selStats.coalesceOnlyIDs {
					if id != 0 {
						coalesceOnlySourceIDs[id] = struct{}{}
					}
				}
			} else {
				autoRequiredContributingPeerIDs = nil
			}
		}
		if selStats.skippedCoalesceForUnrelatedStale && opts.runFollowUpCoalesce != nil {
			*opts.runFollowUpCoalesce = true
		}
		if opts.firstPassSelectedLiveBytes != nil {
			var selectedLive int64
			for id := range sourceIDs {
				sz := fileSize(files[id])
				live := liveByID[id]
				if live < 0 {
					live = 0
				}
				if sz > 0 && live > sz {
					live = sz
				}
				selectedLive += live
			}
			*opts.firstPassSelectedLiveBytes = selectedLive
		}
		restrictSource = true
		sourceSegmentCount = len(sourceIDs)
		stats.SourceSegmentsRequested = sourceSegmentCount
		sourceSegmentBytes = make(map[uint32]int64, len(sourceIDs))
		for id := range sourceIDs {
			sourceSegmentBytes[id] = fileSize(files[id])
		}
	} else if remoteSegs > 0 {
		// Full online rewrite in hybrid mode must only rewrite pointers in local
		// mutable segments and never touch immutable remote segments.
		sourceIDs = make(map[uint32]struct{}, len(oldValueIDs))
		sourceSegmentBytes = make(map[uint32]int64, len(oldValueIDs))
		for id := range oldValueIDs {
			sourceIDs[id] = struct{}{}
			sourceSegmentBytes[id] = fileSize(files[id])
		}
		restrictSource = true
		sourceSegmentCount = len(sourceIDs)
		stats.SourceSegmentsRequested = sourceSegmentCount
	}
	if !restrictSource && (opts.RequireSegmentCountReduction || opts.RequireMultipleContributingSources || autoRequireMultipleContributingSources) {
		// Derive unrestricted local rewrite segment count and source accounting
		// from the eligible local segments in oldValueIDs (remote segments are
		// already excluded when !AllowRemoteRehydration).
		sourceIDs = make(map[uint32]struct{}, len(oldValueIDs))
		sourceSegmentBytes = make(map[uint32]int64, len(oldValueIDs))
		for id := range oldValueIDs {
			sourceIDs[id] = struct{}{}
			sourceSegmentBytes[id] = fileSize(files[id])
		}
		sourceSegmentCount = len(sourceIDs)
		stats.SourceSegmentsRequested = sourceSegmentCount
	}
	if len(opts.CoalesceOnlySourceFileIDs) > 0 {
		for _, id := range opts.CoalesceOnlySourceFileIDs {
			if id == 0 {
				continue
			}
			inSources := false
			if restrictSingleID {
				inSources = id == singleSourceID
			} else if restrictSource {
				_, inSources = sourceIDs[id]
			} else if len(sourceIDs) > 0 {
				_, inSources = sourceIDs[id]
			} else {
				_, inSources = oldValueIDs[id]
			}
			if !inSources {
				continue
			}
			if coalesceOnlySourceIDs == nil {
				coalesceOnlySourceIDs = make(map[uint32]struct{}, len(opts.CoalesceOnlySourceFileIDs))
			}
			coalesceOnlySourceIDs[id] = struct{}{}
		}
	}
	if sourceSegmentCount > 0 && stats.SourceBytesRequested == 0 {
		if restrictSingleID {
			if size, ok := sourceSegmentBytes[singleSourceID]; ok && size > 0 {
				stats.SourceBytesRequested = size
			}
		} else {
			var requestedBytes int64
			for _, size := range sourceSegmentBytes {
				if size > 0 {
					requestedBytes += size
				}
			}
			stats.SourceBytesRequested = requestedBytes
		}
	}
	if opts.capturedSourceSizes != nil && len(sourceSegmentBytes) > 0 {
		sizesCopy := make(map[uint32]int64, len(sourceSegmentBytes))
		for id, size := range sourceSegmentBytes {
			if size > 0 {
				sizesCopy[id] = size
			} else {
				sizesCopy[id] = 0
			}
		}
		*opts.capturedSourceSizes = sizesCopy
	}
	if restrictSource && sourceSegmentCount == 0 {
		// No source segments selected: this rewrite pass is a no-op.
		db.populateNoSourceOnlineRewriteCounters(opts, &stats)
		releaseSet()
		stats.SegmentsAfter = stats.SegmentsBefore
		stats.BytesAfter = stats.BytesBefore
		return stats, nil
	}
	callerHasContributorGuard := opts.RequireSegmentCountReduction || opts.RequireMultipleContributingSources || len(opts.RequiredContributingPeerIDs) > 0
	var requiredContributingPeers map[uint32]struct{}
	if opts.RequireMultipleContributingSources && len(opts.RequiredContributingPeerIDs) > 0 {
		requiredContributingPeers = make(map[uint32]struct{}, len(opts.RequiredContributingPeerIDs))
		for _, id := range opts.RequiredContributingPeerIDs {
			if id != 0 {
				requiredContributingPeers[id] = struct{}{}
			}
		}
		if len(requiredContributingPeers) == 0 {
			requiredContributingPeers = nil
		}
	}
	countSurviving := func(peerSet map[uint32]struct{}) int {
		n := 0
		if restrictSource {
			for id := range peerSet {
				if _, ok := sourceIDs[id]; ok {
					n++
				}
			}
			return n
		}
		for id := range peerSet {
			if _, ok := oldValueIDs[id]; ok {
				n++
			}
		}
		return n
	}
	survivingSourceCount := sourceSegmentCount
	if len(requiredContributingPeers) > 0 {
		survivingSourceCount = countSurviving(requiredContributingPeers)
	}
	survivingAutoCount := sourceSegmentCount
	if len(autoRequiredContributingPeerIDs) > 0 {
		survivingAutoCount = countSurviving(autoRequiredContributingPeerIDs)
	}
	if ((opts.RequireSegmentCountReduction || opts.RequireMultipleContributingSources) && survivingSourceCount < 2) ||
		(autoRequireMultipleContributingSources && survivingAutoCount < 2) {
		// Segment-count reduction and multi-contributor coalescing require at
		// least two surviving sources (checked independently for caller and
		// auto mixed-plan peer sets); do not rewrite a lone segment when a
		// peer is missing or invalid.
		db.populateNoSourceOnlineRewriteCounters(opts, &stats)
		releaseSet()
		stats.SegmentsAfter = stats.SegmentsBefore
		stats.BytesAfter = stats.BytesBefore
		stats.SegmentCountReductionAborted = true
		return stats, nil
	}
	deferPublishForSegmentReduction := (isCoalesceOnlyPlan || opts.RequireSegmentCountReduction || opts.RequireMultipleContributingSources || autoRequireMultipleContributingSources) && sourceSegmentCount >= 2
	skipGroupIDs := sourceIDs
	skipGroupSizes := sourceSegmentBytes
	if deferPublishForSegmentReduction && len(skipGroupIDs) == 0 && !restrictSource {
		skipGroupIDs = oldValueIDs
		skipGroupSizes = make(map[uint32]int64, len(oldValueIDs))
		for id := range oldValueIDs {
			skipGroupSizes[id] = fileSize(files[id])
		}
	}
	if (isCoalesceOnlyPlan || opts.RequireSegmentCountReduction) && deferPublishForSegmentReduction {
		if skipGroups := db.snapshotRewriteCoalesceSkipGroups(); len(skipGroups) > 0 {
			liveForKey := sourceLiveByID
			if liveForKey == nil {
				liveForKey, _ = db.estimateValueLogLiveBytesBySegment(ctx)
			}
			if rewriteCoalesceGroupSkipped(skipGroups, db.effectiveValueLogRewriteMaxSegmentBytes(opts), normalizeValueLogRewriteBatchSize(opts.BatchSize), opts.MaxCopiedBytes, skipGroupIDs, skipGroupSizes, liveForKey) {
				db.populateNoSourceOnlineRewriteCounters(opts, &stats)
				releaseSet()
				stats.SegmentsAfter = stats.SegmentsBefore
				stats.BytesAfter = stats.BytesBefore
				stats.SegmentCountReductionAborted = true
				return stats, nil
			}
		}
	}
	type pendingRewriteSwapBatch struct {
		root            maintenanceRoot
		collectionState *collectionRewriteRootState
		swaps           []rewriteSwap
	}
	const deferredBatchMetaSize = int64(unsafe.Sizeof(pendingRewriteSwapBatch{}))
	var (
		pendingCoalesceBatches   []pendingRewriteSwapBatch
		pendingCoalesceSwapCount int
		deferredAllArenasCap     int64
		contributingSourceIDs    map[uint32]struct{}
	)
	if deferPublishForSegmentReduction {
		contributingSourceIDs = make(map[uint32]struct{}, sourceSegmentCount)
	}
	coalesceSegmentsRegistered := false

	nextRID := uint64(0)
	var (
		segments     []logSegment
		lane         uint32
		startSeq     uint32
		leafStartSeq uint32
		needSegScan  = true
	)
	if db.valueLogManager != nil {
		if hintLane, hintSeq, ok := db.valueLogManager.RewriteLaneHint(); ok {
			if !(db.indexOuterLeavesInValueLog && hintLane == rewriteLeafLogLaneID) {
				probePath := filepath.Join(resolveStorageLayout(db.dir).valueVLogDir, fmt.Sprintf("value-l%d-%06d.log", hintLane, hintSeq+1))
				if _, statErr := os.Stat(probePath); statErr == nil {
					needSegScan = true
				} else if os.IsNotExist(statErr) {
					lane, startSeq = hintLane, hintSeq
					if db.indexOuterLeavesInValueLog {
						leafStartSeq = maxRewriteLaneSeqFromSet(set, rewriteLeafLogLaneID)
					}
					needSegScan = false
				} else {
					releaseSet()
					return stats, statErr
				}
			}
		}
	}
	if !needSegScan && opts.ReserveRIDs == nil {
		segments, err = listValueLogSegments(db.dir)
		if err != nil {
			releaseSet()
			return stats, fmt.Errorf("list value-log segments for rewrite rid selection in %s: %w", db.dir, err)
		}
		nextRID, err = scanRewriteRIDStartContext(ctx, segments)
		if err != nil {
			releaseSet()
			return stats, fmt.Errorf("scan rewrite rid start in %s: %w", db.dir, err)
		}
	}
	rewriteTier := effectiveRewriteTier(opts.compressionTier)
	rewriteIntent := db.compressPolicyIntent(rewriteTier)
	rewriteDec := compresspolicy.Resolve(rewriteIntent, compresspolicy.StreamObservation{})

	// Probe selected source value-log segments while the ValueLogSet is still
	// retained so dead-byte rewrites respect Pareto keep-MinLZ / emit-raw rules
	// and GoalAuto tiered ZSTD levels, and sample holdout payloads if value
	// dictionary admission verification will run.
	var (
		sourcePromoByFile map[uint32]compresspolicy.PromotionDecision
		sourcePromo       compresspolicy.PromotionDecision
		sourcePromoProbed bool
		valueDictHoldout  [][]byte
		probeSourceIDs    []uint32
	)
	if restrictSingleID {
		probeSourceIDs = []uint32{singleSourceID}
	} else if len(sourceIDs) > 0 {
		probeSourceIDs = make([]uint32, 0, len(sourceIDs))
		for id := range sourceIDs {
			probeSourceIDs = append(probeSourceIDs, id)
		}
		sort.Slice(probeSourceIDs, func(i, j int) bool { return probeSourceIDs[i] < probeSourceIDs[j] })
	} else {
		probeSourceIDs = make([]uint32, 0, len(files))
		for id := range files {
			probeSourceIDs = append(probeSourceIDs, id)
		}
		sort.Slice(probeSourceIDs, func(i, j int) bool { return probeSourceIDs[i] < probeSourceIDs[j] })
	}
	explicitBlockPin := intentHasExplicitBlockCodecPin(rewriteIntent)
	if len(probeSourceIDs) > 0 {
		if !explicitBlockPin {
			var promoErr error
			sourcePromoByFile, sourcePromo, sourcePromoProbed, promoErr = evaluateValueLogFilesPromotionPerFile(ctx, files, probeSourceIDs, rewriteIntent)
			if promoErr != nil {
				releaseSet()
				return stats, promoErr
			}
		}
		if allowValueRewriteDictForIntent(rewriteIntent) &&
			!(sourcePromoProbed && sourcePromo.Incompressible) &&
			db.valueLogDictCurrentForClass != nil &&
			db.valueLogDictLookup != nil {
			dictSampleIDs := make([]uint32, 0, len(probeSourceIDs))
			for _, id := range probeSourceIDs {
				if dec, ok := sourcePromoByFile[id]; ok && (dec.Incompressible || dec.Action == compresspolicy.PromotionKeepMinLZ) {
					continue
				}
				dictSampleIDs = append(dictSampleIDs, id)
			}
			if len(dictSampleIDs) > 0 {
				var sampleErr error
				valueDictHoldout, sampleErr = sampleValueLogFilesPayloadsForDictHoldout(ctx, files, dictSampleIDs, dictHoldoutMaxSamples, dictHoldoutMaxRawBytes)
				if sampleErr != nil {
					releaseSet()
					return stats, sampleErr
				}
			}
		}
	}
	releaseSet()
	if needSegScan {
		segments, err = rewriteWALSegmentsLister(db.dir)
		if err != nil {
			return stats, err
		}
		reserved := rewriteReservedLanes(db.valueLogManager, db.indexOuterLeavesInValueLog)
		lane, startSeq = chooseRewriteLane(segments, reserved...)
		if db.indexOuterLeavesInValueLog {
			leafStartSeq = maxRewriteLaneSeq(segments, rewriteLeafLogLaneID)
		}
	}
	if db.valueLogManager != nil {
		if remoteMax := db.valueLogManager.RemoteMaxSeqByLane(); len(remoteMax) > 0 {
			if rSeq := remoteMax[lane]; rSeq > startSeq {
				startSeq = rSeq
			}
			if db.indexOuterLeavesInValueLog {
				if rLeafSeq := remoteMax[rewriteLeafLogLaneID]; rLeafSeq > leafStartSeq {
					leafStartSeq = rLeafSeq
				}
			}
		}
	}
	if opts.ReserveRIDs == nil && nextRID == 0 {
		nextRID, err = scanRewriteRIDStartContext(ctx, segments)
		if err != nil {
			return stats, fmt.Errorf("scan rewrite rid start in %s: %w", db.dir, err)
		}
	}
	ridAlloc := newRewriteRIDAllocator(nextRID, opts.ReserveRIDs)
	var coldValueFrameCap int
	maxBytes := db.effectiveValueLogRewriteMaxSegmentBytes(opts)
	// Cold compaction writes to a fresh lane. Its newest segment stays
	// active for rewrite selection, and any surviving group member keeps
	// its entire frame live. Honor smaller configured cold targets so
	// earlier segments can become independently reclaimable.
	if opts.MaxSegmentBytes <= 0 &&
		rewriteTier == compresspolicy.TierColdCompact &&
		db.valueLogGenerationPolicy == ValueLogGenerationHotWarmCold && db.valueLogColdSegmentTarget > 0 {
		// One live slot retains the whole frame. Give a small cold
		// segment independent units of reclamation even when values
		// survive in several parts of the segment. Single large values
		// still occupy a frame of their own.
		coldValueFrameCap = max(1, int(maxBytes/16))
	}
	layout := resolveStorageLayout(db.dir)
	writer := newRewriteWriter(layout.valueVLogDir, lane, startSeq, maxBytes, db.valueLogIdentityPins)
	if deferPublishForSegmentReduction {
		writer.hideUnpublishedManager = db.valueLogManager
	}
	writer.laneOverflow = newRewriteLaneOverflowFunc(db.dir, db.valueLogManager, db.indexOuterLeavesInValueLog)
	writer.laneRecycle = db.recycleRewriteLaneSeq
	writer.seqRecycler = db.valueLogSeqRecycler
	writer.onRecycledLeaf = db.noteRecycledLeafRawFileID
	writer.onAbortedLeaf = db.forgetRecycledLeafRawFileID
	writer.coldValueFrameCap = coldValueFrameCap
	writer.cipher = db.frameCipher
	if db.indexOuterLeavesInValueLog {
		writer.ConfigureLeafLog(layout.leafVLogDir, rewriteLeafLogLaneID, leafStartSeq)
	}
	baseBlockEnabled := rewriteDec.Enabled
	baseBlockCodec := db.valueLogBlockCodecForTier(rewriteTier)
	baseBlockZSTDLevel := zstdEncoderLevelFromPolicy(rewriteDec.ZSTDLevel)
	writer.blockCompression = baseBlockEnabled
	writer.setLeafBlockCompression(baseBlockEnabled)
	writer.blockCodec = baseBlockCodec
	writer.leafBlockCodec = db.leafPageBlockCodecForTier(rewriteTier)
	writer.blockZSTDLevel = baseBlockZSTDLevel
	writer.leafBlockZSTDLevel = baseBlockZSTDLevel
	if effectiveLeafPackGoal(rewriteIntent) == compresspolicy.GoalStorageDense && rewriteTier == compresspolicy.TierColdCompact {
		writer.valueDictDisableFastDecode = true
		writer.leafDictDisableFastDecode = true
	}
	// Locks held: maintenanceMu only; db.mu and writeMu are not held during
	// rewrite promotion probing or counter recording.
	applyPromotionDecisionToRewriteWriter(writer, rewriteDec, sourcePromo, sourcePromoProbed, false)
	skipOverride, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
		rewriteDec,
		sourcePromoByFile,
		sourcePromo,
		sourcePromoProbed,
		baseBlockEnabled,
		baseBlockCodec,
		baseBlockZSTDLevel,
	)
	stats.CompressionCounters = buildOnlineRewriteCounters(rewriteIntent, rewriteDec, sourcePromo, sourcePromoProbed, winnerEnabled, winnerCodec, winnerLevel, skipOverride)
	writer.blockBatchMaxKLimit = rewriteDec.MaxFrameK
	writer.blockBatchMaxRawCap = rewriteDec.TargetFrameBytes
	if allowValueRewriteDictForIntent(rewriteIntent) &&
		writer.blockCompression &&
		!(sourcePromoProbed && sourcePromo.Incompressible) &&
		db.valueLogDictCurrentForClass != nil &&
		db.valueLogDictLookup != nil {
		dictID, err := db.valueLogDictCurrentForClass(ctx, "single_value")
		if err != nil {
			return stats, err
		}
		if dictID != 0 {
			dictBytes, err := db.valueLogDictLookup(dictID)
			if err != nil {
				return stats, err
			}
			if len(dictBytes) > 0 {
				admit := true
				if len(valueDictHoldout) > 0 {
					_, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(rewriteIntent)
					dictLevel := targetLevel
					if sourcePromoProbed && compresspolicy.IsZSTDCodec(sourcePromo.TargetCodec) {
						dictLevel = sourcePromo.TargetZSTDLevel
					}
					cohortBytes := int64(0)
					if db.valueLogManager != nil {
						if curSet := db.valueLogManager.CurrentSetNoRefresh(); curSet != nil {
							cohortBytes = valueLogSetLocalBytes(curSet, false)
							_ = db.valueLogManager.Release(curSet)
						}
					}
					adm := verifyDictAdmissionOnSamplesForCohort(rewriteIntent, dictBytes, valueDictHoldout, targetCodec, zstdEncoderLevelFromPolicy(targetLevel), rewriteDictEncoderLevelFromCandidate(dictLevel), cohortBytes, false)
					admit = adm.Admit
				}
				if admit {
					writer.SetValueDictMode(dictID, dictBytes)
				}
			}
		}
	}
	if db.indexOuterLeavesInValueLog && allowRewriteDictForIntent(rewriteIntent) {
		leafDictID, leafDictBytes, leafDictUseRawPages, err := db.prepareCurrentRewriteLeafDictForIntent(rewriteIntent)
		if err != nil {
			return stats, err
		}
		if leafDictID != 0 && len(leafDictBytes) > 0 {
			writer.SetLeafDictMode(leafDictID, leafDictBytes, leafDictUseRawPages)
		}
	}
	defer func() { _ = writer.Close() }()

	batchSize := normalizeValueLogRewriteBatchSize(opts.BatchSize)
	swaps := make([]rewriteSwap, 0, batchSize)
	batchCreatedIDs := make([]uint32, 0, 4)
	var (
		lastRegisteredCreatedID uint32
		hasLastRegisteredID     bool
	)
	localityPolicy := normalizeValueLogRewriteLocalityPolicy(opts.LocalityPolicy)
	candidates := make([]rewriteCandidate, 0, batchSize)
	var candidateKeyArena []byte
	if !deferPublishForSegmentReduction {
		candidateKeyArena = make([]byte, 0, 16<<10)
	}
	// Seed decode scratch so ReadUnsafeTo can immediately reuse caller-owned
	// storage for grouped compressed reads instead of allocating per-record.
	const rewriteReadScratchInitCap = 1024
	rewriteReadScratch := make([]byte, 0, rewriteReadScratchInitCap)
	var canceledErr error
	publishedAnyBatch := false
	readRefreshRetried := false
	maxCopiedBytes := opts.MaxCopiedBytes
	if maxCopiedBytes < 0 {
		maxCopiedBytes = 0
	}
	selectedSourceBytes := int64(0)

	snap := db.AcquireSnapshot()
	scanSnapClosed := false
	closeScanSnap := func(dst *error) {
		if scanSnapClosed {
			return
		}
		scanSnapClosed = true
		closeRewriteSnapshot(dst, snap)
	}
	// Keep the scan snapshot pinned through deferred publication so concurrent
	// durable publications cannot retire and reuse captured system/collection
	// root page IDs before pendingCoalesceBatches finish applying.
	defer closeScanSnap(&err)
	if snap == nil {
		err = fmt.Errorf("missing snapshot")
		closeScanSnap(&err)
		return stats, err
	}
	if snap.state == nil {
		err = fmt.Errorf("missing snapshot state")
		closeScanSnap(&err)
		return stats, err
	}
	if snap.idx == nil {
		err = fmt.Errorf("missing snapshot index")
		closeScanSnap(&err)
		return stats, err
	}
	if snap.idx.pager == nil {
		err = fmt.Errorf("missing snapshot pager")
		closeScanSnap(&err)
		return stats, err
	}
	roots, err := maintenanceRootsForSnapshot(snap)
	if err != nil {
		closeScanSnap(&err)
		return stats, err
	}
	var (
		cachedSegmentsByRoot  map[uint64]map[uint32]struct{}
		cachedRootUsesLeafLog map[uint64]bool
	)
	if precomputedAuditUsed && opts.precomputedAudit != nil {
		if snapToken, ok := stateTokenFromState(snap.state); ok &&
			snapToken == opts.precomputedAudit.stateToken &&
			snap.state.ValueLogSet != nil &&
			valueLogFileMapsMatch(snap.state.ValueLogSet.Files, opts.precomputedAudit.valueLogFiles) {
			cachedSegmentsByRoot = opts.precomputedAudit.referencedSegmentsByRoot
			cachedRootUsesLeafLog = opts.precomputedAudit.rootUsesAllOuterLeafRefs
		}
	}
	if cachedSegmentsByRoot == nil {
		if cacheKey, ok := rewritePlanLiveBytesKeyForState(snap.state); ok {
			cachedSegmentsByRoot, cachedRootUsesLeafLog, _ = db.loadCachedValueLogRewriteRootHints(cacheKey)
		}
	}
	var (
		descriptorAliases map[uint64][][]byte
		descriptorsLoaded bool
	)
	resolveCollectionState := func(root maintenanceRoot) (*collectionRewriteRootState, error) {
		if root.kind != maintenanceRootCollection || root.rootID == 0 {
			return nil, nil
		}
		if !descriptorsLoaded {
			descriptors, err := vacuumCollectCollectionRootDescriptors(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
			if err != nil {
				return nil, fmt.Errorf("vlog-rewrite: collect collection root descriptors: %w", err)
			}
			descriptorAliases = valueLogRewriteCollectionRootDescriptorAliasMap(descriptors)
			descriptorsLoaded = true
		}
		var (
			storagePolicy          OrderedRootStoragePolicy
			zeroOuterLeafRefs      bool
			zeroOuterLeafRefsKnown bool
		)
		if cachedUseLeafLog, ok := cachedRootUsesLeafLog[root.rootID]; ok {
			if cachedUseLeafLog {
				storagePolicy = OrderedRootStorageValueLogLeaves
				zeroOuterLeafRefsKnown = true
			} else {
				storagePolicy = OrderedRootStoragePagerLeaves
			}
		} else {
			var err error
			storagePolicy, zeroOuterLeafRefs, err = valueLogRewriteInspectCollectionRootStorage(snap.idx.pager, root.rootID)
			if err != nil {
				return nil, fmt.Errorf("vlog-rewrite: inspect collection root %q storage: %w", string(root.descriptorKey), err)
			}
			zeroOuterLeafRefsKnown = true
		}
		aliases := cloneCollectionRootDescriptorAliases(descriptorAliases[root.rootID])
		if len(aliases) == 0 && len(root.descriptorKey) > 0 {
			aliases = append(aliases, append([]byte(nil), root.descriptorKey...))
		}
		return &collectionRewriteRootState{
			descriptorKey:          append([]byte(nil), root.descriptorKey...),
			descriptorAliases:      aliases,
			rootID:                 root.rootID,
			inspectedRootID:        root.rootID,
			systemRoot:             snap.state.SystemRootPageID,
			systemEpochSet:         !deferPublishForSegmentReduction,
			storagePolicy:          storagePolicy,
			zeroOuterLeafRefs:      zeroOuterLeafRefs,
			zeroOuterLeafRefsKnown: zeroOuterLeafRefsKnown,
		}, nil
	}

	flushBatch := func(root maintenanceRoot, collectionStatePtr **collectionRewriteRootState) error {
		if len(candidates) == 0 {
			return nil
		}
		var collectionState *collectionRewriteRootState
		if collectionStatePtr != nil {
			collectionState = *collectionStatePtr
		}
		if root.kind == maintenanceRootCollection && collectionState == nil {
			resolved, err := resolveCollectionState(root)
			if err != nil {
				return err
			}
			collectionState = resolved
			if collectionStatePtr != nil {
				*collectionStatePtr = resolved
			}
		}
		orderRewriteCandidates(candidates, localityPolicy)
		swaps = swaps[:0]
		batchCreatedIDs = batchCreatedIDs[:0]
		startRID, err := ridAlloc.Reserve(len(candidates))
		if err != nil {
			return err
		}
		for _, candidate := range candidates {
			if rewriteReadScratch == nil {
				rewriteReadScratch = make([]byte, 0, rewriteReadScratchInitCap)
			}
			val, usedScratch, err := db.valueLogManager.ReadUnsafeTo(candidate.oldPtr, rewriteReadScratch)
			if err != nil && errors.Is(err, valuelog.ErrFileNotFound) && !readRefreshRetried {
				if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
					return refreshErr
				}
				readRefreshRetried = true
				val, usedScratch, err = db.valueLogManager.ReadUnsafeTo(candidate.oldPtr, rewriteReadScratch)
			}
			if err != nil {
				return err
			}
			var newPtr page.ValuePtr
			if root.kind == maintenanceRootSystem {
				// System-tree value-log pointers (e.g., dicts/templates) must
				// always remain unencoded (dictID=0, templateID=0) so decoding
				// never recurses into dictionary/template lookup.
				newPtr, err = writer.appendRawUnencodedValue(startRID, val)
			} else if segPromo, ok := sourcePromoByFile[candidate.oldPtr.FileID]; ok {
				switch segPromo.Action {
				case compresspolicy.PromotionEmitRaw:
					newPtr, err = writer.appendRawUnencodedValue(startRID, val)
				case compresspolicy.PromotionKeepMinLZ:
					if err = writer.setRuntimeBlockCodec(valuelog.BlockCodecMinLZ, true, zstd.SpeedFastest); err == nil {
						newPtr, err = writer.appendValueWithDict(0, nil, startRID, val)
					}
				case compresspolicy.PromotionUpgrade:
					if err = writer.setRuntimeBlockCodec(segPromo.TargetCodec, true, zstdEncoderLevelFromPolicy(segPromo.TargetZSTDLevel)); err == nil {
						newPtr, err = writer.appendValue(startRID, val)
					}
				default:
					codec := segPromo.TargetCodec
					if codec == valuelog.BlockCodecNone {
						codec = baseBlockCodec
					}
					if err = writer.setRuntimeBlockCodec(codec, baseBlockEnabled, baseBlockZSTDLevel); err == nil {
						newPtr, err = writer.appendValue(startRID, val)
					}
				}
			} else {
				if err = writer.setRuntimeBlockCodec(baseBlockCodec, baseBlockEnabled, baseBlockZSTDLevel); err == nil {
					newPtr, err = writer.appendValue(startRID, val)
				}
			}
			if err != nil {
				return err
			}
			if usedScratch {
				// Reuse decode storage across records to reduce alloc churn while
				// bounding retained capacity to avoid RSS blow-ups on outliers.
				if cap(val) > rewriteReadScratchMaxCap {
					rewriteReadScratch = nil
				} else {
					rewriteReadScratch = val[:0]
				}
			}
			startRID++
			stats.RecordsCopied++
			stats.ValueRecordsCopied++
			stats.ValueBytesCopied += int64(len(val))
			if candidate.sourceBytes > 0 {
				stats.SourceBytesProcessed += candidate.sourceBytes
			}
			// rewriteWriter appends monotonically by segment; IDs only change on
			// rotate and never return to a prior segment.
			if len(batchCreatedIDs) == 0 || batchCreatedIDs[len(batchCreatedIDs)-1] != newPtr.FileID {
				batchCreatedIDs = append(batchCreatedIDs, newPtr.FileID)
			}
			swaps = append(swaps, rewriteSwap{
				key:    candidate.key,
				oldPtr: candidate.oldPtr,
				newPtr: newPtr,
			})
			if contributingSourceIDs != nil {
				contributingSourceIDs[candidate.oldPtr.FileID] = struct{}{}
			}
		}
		if deferPublishForSegmentReduction {
			batchCount := len(swaps)
			totalCount := pendingCoalesceSwapCount + batchCount
			baseBytes := int64(totalCount)*deferredRewriteSwapStructSize + deferredAllArenasCap + int64(cap(candidateKeyArena))
			if totalCount > deferredRewriteSwapMaxCount || baseBytes > deferredRewriteSwapMaxBytes {
				return ErrDeferredRewriteSwapCapExceeded
			}
			curLen := len(pendingCoalesceBatches)
			curCap := cap(pendingCoalesceBatches)
			nextCap := curCap
			if curLen == curCap {
				maxBatches := int((deferredRewriteSwapMaxBytes - baseBytes) / deferredBatchMetaSize)
				if maxBatches < curLen+1 {
					return ErrDeferredRewriteSwapCapExceeded
				}
				nextCap = curLen * 2
				if nextCap < 1 {
					nextCap = 1
				}
				if nextCap > maxBatches {
					nextCap = maxBatches
				}
			}
			if int64(nextCap)*deferredBatchMetaSize > deferredRewriteSwapMaxBytes-baseBytes {
				return ErrDeferredRewriteSwapCapExceeded
			}
			pendingCoalesceSwapCount = totalCount
			if curLen == curCap {
				grown := make([]pendingRewriteSwapBatch, curLen, nextCap)
				copy(grown, pendingCoalesceBatches)
				pendingCoalesceBatches = grown
			}
			pendingCoalesceBatches = append(pendingCoalesceBatches, pendingRewriteSwapBatch{
				root:            root,
				collectionState: collectionState,
				swaps:           append([]rewriteSwap(nil), swaps...),
			})
			candidates = candidates[:0]
			// Keep candidateKeyArena alive across deferred batches so small
			// BatchSize runs share 16 KiB slabs instead of allocating and
			// charging a fresh 16 KiB backing array per batch.
			return nil
		}
		if opts.SyncEachBatch {
			if err := writer.Sync(); err != nil {
				return err
			}
		} else {
			if err := writer.Flush(); err != nil {
				return err
			}
		}
		// Register rewrite-created segments before publishing pointer swaps so
		// finalizeCommit can stay on CurrentSetNoRefresh and avoid full scans.
		var registerErr error
		lastRegisteredCreatedID, hasLastRegisteredID, registerErr = db.registerRewriteCreatedValueLogSegments(batchCreatedIDs, lastRegisteredCreatedID, hasLastRegisteredID)
		if registerErr != nil {
			return registerErr
		}
		if err := db.applyRewriteSwapBatchToMaintenanceRootWithOwner(root, collectionState, swaps, opts.SyncEachBatch, owner); err != nil {
			return err
		}
		// Mark true once flushBatch registers segments and finishes apply so
		// manager-registered outputs always take normal retirement cleanup.
		publishedAnyBatch = true
		candidates = candidates[:0]
		if cap(candidateKeyArena) > rewriteKeyArenaMaxCap {
			candidateKeyArena = nil
		} else {
			candidateKeyArena = candidateKeyArena[:0]
		}
		return nil
	}

	stopScanning := false
	budgetSkippedRecord := false
	trackSourceBytes := maxCopiedBytes > 0 || deferPublishForSegmentReduction
	var seenGroupedSourceFrames map[groupedRecordKey]struct{}
	if trackSourceBytes {
		seenGroupedSourceFrames = make(map[groupedRecordKey]struct{})
	}
	scanRoot := func(root maintenanceRoot) error {
		if root.rootID == 0 {
			return nil
		}
		var collectionState *collectionRewriteRootState
		runValueLogRewriteScanRootHook(root.rootID)

		processCandidate := func(unsafeKey []byte, oldPtr page.ValuePtr, flags byte) error {
			if flags&node.FlagPointer == 0 || !page.IsValueLogFileID(oldPtr.FileID) {
				return nil
			}
			if restrictSource {
				if restrictSingleID {
					if oldPtr.FileID != singleSourceID {
						return nil
					}
				} else {
					if _, ok := sourceIDs[oldPtr.FileID]; !ok {
						return nil
					}
				}
				if sourceChunkSet != nil {
					ok, chunkErr := rewriteSourceChunkSelected(oldPtr, sourceChunkSet, sourceChunkBytes)
					if chunkErr != nil {
						return chunkErr
					}
					if !ok {
						return nil
					}
				}
			}
			sourceBytes := int64(0)
			if trackSourceBytes {
				if page.ValuePtrIsGrouped(oldPtr) {
					gk, gkErr := groupedRecordKeyForPtr(oldPtr)
					if gkErr != nil {
						return gkErr
					}
					if _, seen := seenGroupedSourceFrames[gk]; !seen {
						recordLen, err := db.valueLogRecordLengthForRewrite(oldPtr)
						if err != nil {
							return err
						}
						sourceBytes = int64(recordLen)
						if maxCopiedBytes > 0 && (opts.strictFirstRecordCopyBudget || deferPublishForSegmentReduction || selectedSourceBytes > 0) && selectedSourceBytes+sourceBytes > maxCopiedBytes {
							budgetSkippedRecord = true
							stopScanning = true
							return nil
						}
						seenGroupedSourceFrames[gk] = struct{}{}
					}
				} else {
					recordLen, err := db.valueLogRecordLengthForRewrite(oldPtr)
					if err != nil {
						return err
					}
					sourceBytes = int64(recordLen)
					if maxCopiedBytes > 0 && (opts.strictFirstRecordCopyBudget || deferPublishForSegmentReduction || selectedSourceBytes > 0) && selectedSourceBytes+sourceBytes > maxCopiedBytes {
						budgetSkippedRecord = true
						stopScanning = true
						return nil
					}
				}
			}
			if deferPublishForSegmentReduction {
				keyLen := int64(len(unsafeKey))
				nextCount := pendingCoalesceSwapCount + len(candidates) + 1
				nextBatchCount := int64(len(pendingCoalesceBatches) + 1)
				if batchCap := int64(cap(pendingCoalesceBatches)); batchCap > nextBatchCount {
					nextBatchCount = batchCap
				}
				nextStructBytes := int64(nextCount)*deferredRewriteSwapStructSize + nextBatchCount*deferredBatchMetaSize
				nextKeyBytes := deferredAllArenasCap + int64(len(candidateKeyArena)) + keyLen
				if nextCount > deferredRewriteSwapMaxCount || nextStructBytes+nextKeyBytes > deferredRewriteSwapMaxBytes {
					return ErrDeferredRewriteSwapCapExceeded
				}
				if keyLen > 0 && len(candidateKeyArena)+len(unsafeKey) > cap(candidateKeyArena) {
					if len(candidateKeyArena) > 0 {
						deferredAllArenasCap += int64(cap(candidateKeyArena))
					}
					maxNewCap := deferredRewriteSwapMaxBytes - nextStructBytes - deferredAllArenasCap
					if maxNewCap < keyLen {
						return ErrDeferredRewriteSwapCapExceeded
					}
					growCap := len(unsafeKey)
					if len(unsafeKey) < 16<<10 && maxNewCap >= 16<<10 {
						growCap = 16 << 10
					}
					candidateKeyArena = make([]byte, 0, growCap)
				}
			}
			keyStart := len(candidateKeyArena)
			candidateKeyArena = append(candidateKeyArena, unsafeKey...)
			key := candidateKeyArena[keyStart:len(candidateKeyArena):len(candidateKeyArena)]
			candidates = append(candidates, rewriteCandidate{
				key:         key,
				oldPtr:      oldPtr,
				sourceBytes: sourceBytes,
			})
			selectedSourceBytes += sourceBytes
			if len(candidates) >= batchSize {
				if err := flushBatch(root, &collectionState); err != nil {
					return err
				}
				if err := ctx.Err(); err != nil {
					canceledErr = err
					stopScanning = true
					return nil
				}
			}
			if maxCopiedBytes > 0 && selectedSourceBytes >= maxCopiedBytes && !deferPublishForSegmentReduction {
				stopScanning = true
				return nil
			}
			return nil
		}

		// Fast path: walk internal nodes sequentially and prefilter outer-leaf
		// grouped frames by their uncompressed ValuePtr summary trailer in
		// physical (FileID, Offset, SubIndex) order, decompressing ONLY leaves
		// whose live subIndex actually references SourceFileIDs (and chunks).
		var errUseIterator = errors.New("rewrite: use iterator fallback")
		scanRootDirect := func() error {
			vset, ok := snap.reader.vlogs.(*valuelog.Set)
			if !ok || vset == nil {
				return errUseIterator
			}
			readChecksum := snap.reader.ReadChecksumEnabled()
			verifyAlways := snap.idx.pager.VerifyOnRead()
			seqReader := vset.NewSequentialReader()
			defer seqReader.Close()

			var (
				win                valuelog.ReadAheadWindow
				frameSummary       valuelog.LeafFrameValuePtrSummary
				scratch            []byte
				leafKeyScratch     []byte
				pendingOuterLeaves []pendingOuterLeaf
				neededItems        []pendingOuterLeaf
				childStacks        = make([][]uint64, 0, 8)
			)
			const maxPendingOuterLeaves = 32 << 10

			scanLeafNode := func(leafBytes []byte, itemPtr page.LeafLogPtr, verifyPageCRC bool, pageCRCVerified bool, recCRCVerified bool) error {
				if len(leafBytes) != page.PageSize {
					return fmt.Errorf("vlog-rewrite: invalid outer leaf size %d for file=%d offset=%d", len(leafBytes), itemPtr.FileID, itemPtr.Offset)
				}
				n := node.NewNodeView(leafBytes)
				if verifyPageCRC && !(pageCRCVerified && recCRCVerified) {
					if !n.VerifyChecksum() {
						return fmt.Errorf("vlog-rewrite: checksum mismatch on outer leaf file=%d offset=%d", itemPtr.FileID, itemPtr.Offset)
					}
				}
				if n.Type() != page.PageTypeLeaf {
					return fmt.Errorf("vlog-rewrite: invalid outer leaf page type %d for file=%d offset=%d", n.Type(), itemPtr.FileID, itemPtr.Offset)
				}
				n.SetKeyScratch(leafKeyScratch)
				count := n.Count()
				var scanErr error
				for i := uint16(0); i < count; i++ {
					if i&63 == 0 {
						if err := ctx.Err(); err != nil {
							canceledErr = err
							break
						}
					}
					key, _, oldPtr, flags, entryErr := n.GetLeafEntryView(i)
					if entryErr != nil {
						scanErr = entryErr
						break
					}
					if err := processCandidate(key, oldPtr, flags); err != nil {
						scanErr = err
						break
					}
					if stopScanning || canceledErr != nil {
						break
					}
				}
				leafKeyScratch = n.TakeKeyScratch()
				return scanErr
			}

			subIndexMatchesFilter := func(subIndex uint8) (bool, error) {
				for _, ptr := range frameSummary.SubIndexPtrs(subIndex) {
					if !page.IsValueLogFileID(ptr.FileID) {
						continue
					}
					if restrictSource {
						if restrictSingleID {
							if ptr.FileID != singleSourceID {
								continue
							}
						} else {
							if _, ok := sourceIDs[ptr.FileID]; !ok {
								continue
							}
						}
						if sourceChunkSet != nil {
							ok, chunkErr := rewriteSourceChunkSelected(ptr, sourceChunkSet, sourceChunkBytes)
							if chunkErr != nil {
								return false, chunkErr
							}
							if !ok {
								continue
							}
						}
					}
					return true, nil
				}
				return false, nil
			}

			decodeAndScanItem := func(item pendingOuterLeaf) error {
				itemPtr := item.ptr()
				data, lease, hit, state, viewErr := snap.reader.ReadLeafLogPageUnsafeViewWithState(itemPtr)
				if viewErr != nil {
					return viewErr
				}
				if hit {
					scanErr := scanLeafNode(data, itemPtr, readChecksum, state.PageChecksumVerified, state.RecordChecksumVerified)
					if lease != nil {
						lease.ReleaseLeafLogPageView()
					}
					return scanErr
				}
				if cap(scratch) < page.PageSize {
					scratch = make([]byte, 0, page.PageSize)
				}
				data, readErr := seqReader.ReadAppend(itemPtr.ValuePtr(), scratch[:0])
				if readErr != nil {
					if !errors.Is(readErr, valuelog.ErrFileNotFound) {
						// Fall back to snapshot reader for non-Set / special errors.
						data, _, state, readErr = snap.reader.ReadLeafLogPageUnsafeToWithStateAndWindow(itemPtr, scratch[:0], &win)
					}
					if readErr != nil {
						return readErr
					}
				} else {
					state = tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
				}
				scratch = data[:0]
				return scanLeafNode(data, itemPtr, readChecksum, state.PageChecksumVerified, state.RecordChecksumVerified)
			}

			flushPending := func() error {
				if len(pendingOuterLeaves) == 0 {
					return nil
				}
				defer func() { pendingOuterLeaves = pendingOuterLeaves[:0] }()
				if len(pendingOuterLeaves) > 1 {
					slices.SortFunc(pendingOuterLeaves, func(a, b pendingOuterLeaf) int {
						if a.fileID != b.fileID {
							return cmp.Compare(a.fileID, b.fileID)
						}
						if a.offset != b.offset {
							return cmp.Compare(a.offset, b.offset)
						}
						if a.groupedSubIndex() != b.groupedSubIndex() {
							return cmp.Compare(a.groupedSubIndex(), b.groupedSubIndex())
						}
						return cmp.Compare(a.pageID, b.pageID)
					})
				}
				for j := 0; j < len(pendingOuterLeaves); {
					if stopScanning || canceledErr != nil {
						return nil
					}
					if err := ctx.Err(); err != nil {
						canceledErr = err
						return nil
					}
					first := pendingOuterLeaves[j]
					firstPtr := first.ptr()
					runEnd := j + 1
					if firstPtr.IsGrouped() {
						for runEnd < len(pendingOuterLeaves) &&
							pendingOuterLeaves[runEnd].fileID == first.fileID &&
							pendingOuterLeaves[runEnd].offset == first.offset {
							runEnd++
						}
					}
					neededItems = neededItems[:0]
					if firstPtr.IsGrouped() {
						hasSummary, sumErr := vset.ReadLeafFrameValuePtrSummary(firstPtr.ValuePtr(), readChecksum, &frameSummary)
						if sumErr != nil {
							return sumErr
						}
						if hasSummary {
							if restrictSource {
								var mayRef bool
								if restrictSingleID {
									mayRef = frameSummary.MayReferenceAny(singleSourceID, nil)
								} else {
									mayRef = frameSummary.MayReferenceAny(0, sourceIDs)
								}
								if !mayRef {
									j = runEnd
									continue
								}
							}
							for idx := j; idx < runEnd; idx++ {
								match, matchErr := subIndexMatchesFilter(pendingOuterLeaves[idx].ptr().GroupedSubIndex())
								if matchErr != nil {
									return matchErr
								}
								if match {
									neededItems = append(neededItems, pendingOuterLeaves[idx])
								}
							}
							if len(neededItems) == 0 {
								j = runEnd
								continue
							}
						} else {
							neededItems = append(neededItems, pendingOuterLeaves[j:runEnd]...)
						}
					} else {
						neededItems = append(neededItems, first)
					}
					for _, item := range neededItems {
						if err := decodeAndScanItem(item); err != nil {
							return err
						}
						if stopScanning || canceledErr != nil {
							return nil
						}
					}
					j = runEnd
				}
				return nil
			}

			var walk func(uint64, int) error
			walk = func(pageID uint64, depth int) error {
				if stopScanning || canceledErr != nil {
					return nil
				}
				if err := ctx.Err(); err != nil {
					canceledErr = err
					return nil
				}
				data, getErr := snap.idx.pager.Get(pageID)
				if getErr != nil {
					return getErr
				}
				n := node.NewNodeView(data)
				if verifyAlways || !snap.idx.pager.IsVerified(pageID) {
					if !n.VerifyChecksum() {
						return fmt.Errorf("vlog-rewrite: checksum mismatch on page %d", pageID)
					}
					if !verifyAlways {
						snap.idx.pager.MarkVerified(pageID)
					}
				}
				switch n.Type() {
				case page.PageTypePrimaryDirectory:
					return errUseIterator
				case page.PageTypeLeaf:
					n.SetKeyScratch(leafKeyScratch)
					count := n.Count()
					var scanErr error
					for i := uint16(0); i < count; i++ {
						if i&63 == 0 {
							if err := ctx.Err(); err != nil {
								canceledErr = err
								break
							}
						}
						key, _, oldPtr, flags, entryErr := n.GetLeafEntryView(i)
						if entryErr != nil {
							scanErr = entryErr
							break
						}
						if err := processCandidate(key, oldPtr, flags); err != nil {
							scanErr = err
							break
						}
						if stopScanning || canceledErr != nil {
							break
						}
					}
					leafKeyScratch = n.TakeKeyScratch()
					return scanErr
				case page.PageTypeInternal:
					for len(childStacks) <= depth {
						childStacks = append(childStacks, nil)
					}
					children := childStacks[depth][:0]
					walkErr := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
						if ptr.HasKnownNoValuePtrs() {
							return nil
						}
						pendingOuterLeaves = append(pendingOuterLeaves, makePendingOuterLeaf(pageID, ptr, 0))
						return nil
					})
					if walkErr != nil {
						childStacks[depth] = children[:0]
						return walkErr
					}
					if len(pendingOuterLeaves) >= maxPendingOuterLeaves {
						if err := flushPending(); err != nil {
							childStacks[depth] = children[:0]
							return err
						}
					}
					if stopScanning || canceledErr != nil {
						childStacks[depth] = children[:0]
						return nil
					}
					if len(children) > 1 {
						slices.Sort(children)
					}
					childStacks[depth] = children
					for i := 0; i < len(children); i++ {
						if err := walk(children[i], depth+1); err != nil {
							childStacks[depth] = children[:0]
							return err
						}
						if stopScanning || canceledErr != nil {
							childStacks[depth] = children[:0]
							return nil
						}
					}
					childStacks[depth] = children[:0]
					return nil
				default:
					return fmt.Errorf("vlog-rewrite: invalid page type %d on page %d", n.Type(), pageID)
				}
			}

			// Peek root page type before processing any candidates so primary
			// directory roots fall back cleanly without duplicate emission.
			rootData, rootGetErr := snap.idx.pager.Get(root.rootID)
			if rootGetErr != nil {
				return rootGetErr
			}
			rootNode := node.NewNodeView(rootData)
			if rootNode.Type() == page.PageTypePrimaryDirectory {
				return errUseIterator
			}

			if err := walk(root.rootID, 0); err != nil {
				return err
			}
			if stopScanning || canceledErr != nil {
				return nil
			}
			return flushPending()
		}

		directErr := scanRootDirect()
		if errors.Is(directErr, errUseIterator) {
			it := tree.New(snap.idx.pager, &snap.reader, root.rootID).
				IteratorWithOptions(nil, nil, tree.IteratorOptions{
					Mode:                           tree.IteratorModePointerProjection,
					SkipKnownInlineOnlyOuterLeaves: true,
				})
			defer func() { _ = it.Close() }()
			for ; it.Valid(); it.Next() {
				if err := ctx.Err(); err != nil {
					canceledErr = err
					break
				}
				unsafeKey := it.UnsafeKey()
				_, oldPtr, flags := it.UnsafeEntry()
				if err := processCandidate(unsafeKey, oldPtr, flags); err != nil {
					return err
				}
				if stopScanning || canceledErr != nil {
					break
				}
			}
			if err := it.Error(); err != nil {
				return err
			}
		} else if directErr != nil {
			return directErr
		}
		if canceledErr == nil {
			if err := flushBatch(root, &collectionState); err != nil {
				return err
			}
		} else {
			// Stop publishing further swaps after cancellation; cleanup below still
			// reconciles already-committed rewrite batches and rewrite-created files.
			swaps = swaps[:0]
			candidates = candidates[:0]
		}
		return nil
	}
	abortUnpublishedDeferred := func(w *rewriteWriter) error {
		cleanupErr := cleanupUnpublishedRewriteWriter(w)
		resetUnpublishedRewriteCopyStats(&stats)
		return cleanupErr
	}
	for _, root := range roots {
		if stopScanning || canceledErr != nil {
			break
		}
		if cachedSegmentsByRoot != nil {
			if rootSegs, known := cachedSegmentsByRoot[root.rootID]; known &&
				!rootReferencesRewriteTarget(rootSegs, restrictSource, restrictSingleID, singleSourceID, sourceIDs) {
				continue
			}
		}
		if err := scanRoot(root); err != nil {
			if deferPublishForSegmentReduction {
				capErr := errors.Is(err, ErrDeferredRewriteSwapCapExceeded)
				cleanupErr := abortUnpublishedDeferred(writer)
				writer = nil
				pendingCoalesceBatches = nil
				if capErr {
					if isCoalesceOnlyPlan ||
						(autoRequireMultipleContributingSources && !callerHasContributorGuard) ||
						(opts.RequireSegmentCountReduction && (len(opts.SourceFileIDs) == 0 || sourceSegmentCount == len(opts.SourceFileIDs))) {
						liveForKey := sourceLiveByID
						var estErr error
						if liveForKey == nil && ctx.Err() == nil {
							liveForKey, estErr = db.estimateValueLogLiveBytesBySegment(ctx)
						}
						if estErr == nil && liveForKey != nil {
							db.recordSwapCapCoalesceGroup(db.effectiveValueLogRewriteMaxSegmentBytes(opts), batchSize, skipGroupIDs, skipGroupSizes, liveForKey)
						}
					}
					if isCoalesceOnlyPlan && !opts.RequireSegmentCountReduction {
						stats.SegmentCountReductionAborted = true
						var closeErr error
						closeScanSnap(&closeErr)
						return stats, joinNonNilErrors(cleanupErr, closeErr)
					}
					if autoRequireMultipleContributingSources && !isCoalesceOnlyPlan && !callerHasContributorGuard && opts.retryStaleOnlyWithoutCoalesce != nil {
						var closeErr error
						closeScanSnap(&closeErr)
						if cleanupErr == nil && closeErr == nil {
							*opts.retryStaleOnlyWithoutCoalesce = true
							return stats, nil
						}
						return stats, joinNonNilErrors(cleanupErr, closeErr)
					}
				}
				err = joinNonNilErrors(err, cleanupErr)
			}
			closeScanSnap(&err)
			return stats, err
		}
	}
	if !deferPublishForSegmentReduction {
		closeScanSnap(&err)
	}
	if err != nil {
		if deferPublishForSegmentReduction {
			err = joinNonNilErrors(err, abortUnpublishedDeferred(writer))
			writer = nil
		}
		return stats, err
	}
	if canceledErr == nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			canceledErr = ctxErr
		}
	}
	if !deferPublishForSegmentReduction && canceledErr != nil && !publishedAnyBatch {
		// No pointer swaps were published before cancellation; clean up the
		// unused writer and return immediately instead of running a
		// non-cancelable full tree scan, GC pass, and health-file rewrite.
		cleanupErr := cleanupUnpublishedRewriteWriter(writer)
		writer = nil
		resetUnpublishedRewriteCopyStats(&stats)
		return stats, joinNonNilErrors(canceledErr, cleanupErr)
	}
	if deferPublishForSegmentReduction {
		if canceledErr != nil {
			canceledErr = joinNonNilErrors(canceledErr, abortUnpublishedDeferred(writer))
			writer = nil
			return stats, canceledErr
		}
		createdForCheck, snapErr := writer.createdSegmentsSnapshot()
		if snapErr != nil {
			snapErr = joinNonNilErrors(snapErr, abortUnpublishedDeferred(writer))
			writer = nil
			return stats, snapErr
		}
		effectiveSourceCount := sourceSegmentCount
		if len(contributingSourceIDs) < effectiveSourceCount {
			effectiveSourceCount = len(contributingSourceIDs)
		}
		needReductionCheck := isCoalesceOnlyPlan || opts.RequireSegmentCountReduction
		onlyCoalesceOnlyContributors := false
		if !needReductionCheck && len(coalesceOnlySourceIDs) > 0 && len(contributingSourceIDs) > 0 {
			onlyCoalesceOnlyContributors = true
			for id := range contributingSourceIDs {
				if _, ok := coalesceOnlySourceIDs[id]; !ok {
					onlyCoalesceOnlyContributors = false
					break
				}
			}
		}
		shouldAbortForReduction := false
		if needReductionCheck || onlyCoalesceOnlyContributors {
			shouldAbortForReduction = budgetSkippedRecord || (len(createdForCheck) > 0 && len(createdForCheck) >= effectiveSourceCount)
		}
		if opts.RequireMultipleContributingSources {
			// Mixed stale + CoalesceOnly ledger: keep valid mixed rewrites
			// where qualifying peers contributed, but abort if losing the
			// stale peer would rewrite a CoalesceOnly peer alone (or alongside
			// only unrelated stale segments). Evaluate independently of
			// RequireSegmentCountReduction so both flags remain enforced.
			if len(requiredContributingPeers) > 0 {
				contributingPeers := 0
				for id := range contributingSourceIDs {
					if _, ok := requiredContributingPeers[id]; ok {
						contributingPeers++
					}
				}
				if contributingPeers < 2 {
					shouldAbortForReduction = true
				}
			} else if len(contributingSourceIDs) < 2 {
				shouldAbortForReduction = true
			}
		}
		if autoRequireMultipleContributingSources {
			if len(autoRequiredContributingPeerIDs) > 0 {
				contributingPeers := 0
				for id := range contributingSourceIDs {
					if _, ok := autoRequiredContributingPeerIDs[id]; ok {
						contributingPeers++
					}
				}
				if contributingPeers < 2 {
					shouldAbortForReduction = true
				}
			} else if len(contributingSourceIDs) < 2 {
				shouldAbortForReduction = true
			}
		}
		if shouldAbortForReduction {
			// Coalescing either skipped an eligible record because copying it
			// would exceed MaxCopiedBytes (which would leave sources
			// referenced and increase segment count) or failed to reduce
			// physical segment count relative to the source segments that
			// actually contributed live swaps (e.g. compressed segments whose
			// decoded payload exceeded target/2, or an explicit pair where one
			// existing peer had become completely unreferenced). Abort without
			// publishing or mutating pointers so repeated passes do not churn.
			if budgetSkippedRecord && opts.MaxCopiedBytes > 0 {
				if (needReductionCheck || (autoRequireMultipleContributingSources && !callerHasContributorGuard)) && len(skipGroupIDs) >= rewriteCoalesceMinCount {
					liveForKey := sourceLiveByID
					var estErr error
					if liveForKey == nil && ctx.Err() == nil {
						liveForKey, estErr = db.estimateValueLogLiveBytesBySegment(ctx)
					}
					if estErr == nil && liveForKey != nil {
						db.recordBudgetCapCoalesceGroup(db.effectiveValueLogRewriteMaxSegmentBytes(opts), opts.MaxCopiedBytes, skipGroupIDs, skipGroupSizes, liveForKey)
					}
				} else if onlyCoalesceOnlyContributors && len(contributingSourceIDs) >= rewriteCoalesceMinCount {
					liveForKey := sourceLiveByID
					var estErr error
					if liveForKey == nil && ctx.Err() == nil {
						liveForKey, estErr = db.estimateValueLogLiveBytesBySegment(ctx)
					}
					if estErr == nil && liveForKey != nil {
						contribSizes := make(map[uint32]int64, len(contributingSourceIDs))
						for id := range contributingSourceIDs {
							contribSizes[id] = skipGroupSizes[id]
						}
						db.recordBudgetCapCoalesceGroup(db.effectiveValueLogRewriteMaxSegmentBytes(opts), opts.MaxCopiedBytes, contributingSourceIDs, contribSizes, liveForKey)
					}
				}
			} else if needReductionCheck && !budgetSkippedRecord && len(createdForCheck) > 0 && len(createdForCheck) >= sourceSegmentCount &&
				len(contributingSourceIDs) == sourceSegmentCount &&
				(isCoalesceOnlyPlan || (opts.RequireSegmentCountReduction && (len(opts.SourceFileIDs) == 0 || sourceSegmentCount == len(opts.SourceFileIDs)))) {
				liveForKey := sourceLiveByID
				var estErr error
				if liveForKey == nil && ctx.Err() == nil {
					liveForKey, estErr = db.estimateValueLogLiveBytesBySegment(ctx)
				}
				if estErr == nil && liveForKey != nil {
					db.recordNonReducibleCoalesceGroup(db.effectiveValueLogRewriteMaxSegmentBytes(opts), skipGroupIDs, skipGroupSizes, liveForKey)
				}
			} else if onlyCoalesceOnlyContributors && !budgetSkippedRecord && len(createdForCheck) > 0 && len(createdForCheck) >= len(contributingSourceIDs) {
				liveForKey := sourceLiveByID
				var estErr error
				if liveForKey == nil && ctx.Err() == nil {
					liveForKey, estErr = db.estimateValueLogLiveBytesBySegment(ctx)
				}
				if estErr == nil && liveForKey != nil {
					contribSizes := make(map[uint32]int64, len(contributingSourceIDs))
					for id := range contributingSourceIDs {
						contribSizes[id] = skipGroupSizes[id]
					}
					db.recordNonReducibleCoalesceGroup(db.effectiveValueLogRewriteMaxSegmentBytes(opts), contributingSourceIDs, contribSizes, liveForKey)
				}
			}
			cleanupErr := abortUnpublishedDeferred(writer)
			writer = nil
			stats.SegmentCountReductionAborted = true
			return stats, cleanupErr
		}
		if opts.SyncEachBatch {
			if err := writer.Sync(); err != nil {
				err = joinNonNilErrors(err, abortUnpublishedDeferred(writer))
				writer = nil
				return stats, err
			}
		} else {
			if err := writer.Flush(); err != nil {
				err = joinNonNilErrors(err, abortUnpublishedDeferred(writer))
				writer = nil
				return stats, err
			}
		}
		if err := ctx.Err(); err != nil {
			err = joinNonNilErrors(err, abortUnpublishedDeferred(writer))
			writer = nil
			return stats, err
		}
		var registeredCreated []rewriteCreatedSegment
		for _, seg := range createdForCheck {
			if err := db.valueLogManager.RegisterSegment(seg.path, seg.fileID); err != nil {
				// No pointer swaps have been published yet: close the writer,
				// remove already-registered segments through valueLogManager
				// BEFORE unlinking unregistered outputs so RemoveSegment never
				// observes ENOENT on an unlinked-while-registered file, and
				// then release the hidden-unpublished marks.
				rollbackErr := cleanupUnpublishedRewriteWriterWithRegistered(writer, db.valueLogManager, registeredCreated)
				resetUnpublishedRewriteCopyStats(&stats)
				writer = nil
				pendingCoalesceBatches = nil
				err = joinNonNilErrors(err, rollbackErr)
				return stats, err
			}
			registeredCreated = append(registeredCreated, seg)
		}
		writer.unhideUnpublishedSegments()
		coalesceSegmentsRegistered = true
		for i, batch := range pendingCoalesceBatches {
			if i > 0 {
				if err := ctx.Err(); err != nil {
					canceledErr = err
					break
				}
			}
			if err := db.applyRewriteSwapBatchToMaintenanceRootWithOwner(batch.root, batch.collectionState, batch.swaps, opts.SyncEachBatch, owner); err != nil {
				return stats, err
			}
			runValueLogRewriteDeferredBatchHook(i)
		}
		pendingCoalesceBatches = nil
		closeScanSnap(&err)
		if err != nil {
			return stats, err
		}
	}
	if err := writer.Sync(); err != nil {
		return stats, err
	}
	newValueIDs, err := writer.createdFileIDs()
	if err != nil {
		return stats, err
	}
	createdSegments, err := writer.createdSegmentsSnapshot()
	if err != nil {
		return stats, err
	}
	if len(createdSegments) > 0 && !coalesceSegmentsRegistered {
		// Avoid scanning the filesystem after rewrite creates new segments; we
		// already know their IDs and paths deterministically.
		for _, seg := range createdSegments {
			if err := db.valueLogManager.RegisterSegment(seg.path, seg.fileID); err != nil {
				return stats, err
			}
		}
	}
	// No more appends are possible in this rewrite. Close the producer before
	// retirement so an unused output can be removed on Windows, where the
	// producer's open file handle prevents reopening the segment for deletion.
	if err := writer.Close(); err != nil {
		return stats, err
	}
	writer = nil
	if canceledErr == nil && len(createdSegments) >= 2 {
		db.recordSizeRotatedCoalescePairs(opts, createdSegments)
	}

	// After swaps are published (i.e. pointer updates have been flushed and made
	// visible), run cleanup against a non-cancelable context. At this point the
	// rewrite is logically committed, so value-log segment bookkeeping must always
	// complete to keep the value-log set and on-disk metadata consistent with the
	// already-committed pointer swaps, even if the caller's context is canceled.
	var referencedAfter map[uint32]struct{}
	if stats.RecordsCopied == 0 &&
		precomputedAuditUsed &&
		opts.precomputedAudit != nil &&
		opts.precomputedAudit.referencedSegments != nil &&
		db.precomputedValueLogRewriteAuditTokenMatches(opts.precomputedAudit) {
		referencedAfter = opts.precomputedAudit.referencedSegments
	} else {
		referencedAfter, err = db.referencedValueLogSegments(context.Background())
		if err != nil {
			return stats, err
		}
	}
	if sourceSegmentCount > 0 {
		if restrictSingleID {
			sourceBytes := sourceSegmentBytes[singleSourceID]
			if _, ok := referencedAfter[singleSourceID]; ok {
				stats.SourceSegmentsStillReferenced = 1
				stats.SourceSegmentsUnreferenced = 0
				stats.SourceBytesStillReferenced = sourceBytes
				stats.SourceBytesUnreferenced = 0
				stats.SourceFileIDsStillReferenced = append(stats.SourceFileIDsStillReferenced, singleSourceID)
			} else {
				stats.SourceSegmentsStillReferenced = 0
				stats.SourceSegmentsUnreferenced = 1
				stats.SourceBytesStillReferenced = 0
				stats.SourceBytesUnreferenced = sourceBytes
				stats.SourceFileIDsUnreferenced = append(stats.SourceFileIDsUnreferenced, singleSourceID)
			}
		} else {
			stillReferenced := 0
			var stillReferencedBytes int64
			var unreferencedBytes int64
			for id := range sourceIDs {
				if _, ok := referencedAfter[id]; ok {
					stillReferenced++
					stats.SourceFileIDsStillReferenced = append(stats.SourceFileIDsStillReferenced, id)
					if size, okSize := sourceSegmentBytes[id]; okSize && size > 0 {
						stillReferencedBytes += size
					}
				} else {
					stats.SourceFileIDsUnreferenced = append(stats.SourceFileIDsUnreferenced, id)
					if size, okSize := sourceSegmentBytes[id]; okSize && size > 0 {
						unreferencedBytes += size
					}
				}
			}
			stats.SourceSegmentsStillReferenced = stillReferenced
			stats.SourceSegmentsUnreferenced = len(sourceIDs) - stillReferenced
			stats.SourceBytesStillReferenced = stillReferencedBytes
			stats.SourceBytesUnreferenced = unreferencedBytes
			sort.Slice(stats.SourceFileIDsStillReferenced, func(i, j int) bool {
				return stats.SourceFileIDsStillReferenced[i] < stats.SourceFileIDsStillReferenced[j]
			})
			sort.Slice(stats.SourceFileIDsUnreferenced, func(i, j int) bool {
				return stats.SourceFileIDsUnreferenced[i] < stats.SourceFileIDsUnreferenced[j]
			})
		}
	}
	if len(remoteFiles) > 0 {
		// Only advertise a mounted remote segment as retired when it is
		// unreferenced across BOTH the visible root AND every independently
		// recoverable durable-root slot / pending publication (matching the
		// recoverable-root authority required before local segment retirement),
		// AND no historical snapshot or in-flight snapshot acquisition pins a
		// commit older than the verified commit sequence.
		recoverableRoots, recErr := db.captureRecoverableRootSetWithMaintenanceLockHeld(context.Background())
		if recErr != nil && !errors.Is(recErr, ErrRecoverableRootSetStale) {
			return stats, recErr
		}
		if recoverableRoots != nil {
			releasedRecoverable := false
			releaseRecoverable := func() {
				if !releasedRecoverable {
					releasedRecoverable = true
					recoverableRoots.Release()
				}
			}
			defer releaseRecoverable()
			recoverableReferenced, refErr := db.referencedValueLogSegmentsForRecoverableRootSet(context.Background(), recoverableRoots)
			if refErr != nil && !errors.Is(refErr, ErrRecoverableRootSetStale) {
				return stats, refErr
			}
			if refErr == nil {
				pendingAppendIDs := db.pendingValueLogAppendFileIDs()
				db.publishPrepareMu.Lock()
				revalErr := recoverableRoots.revalidateWithPublishPrepareLockHeld()
				verifiedCommitSeq := db.currentCommitSeq()
				db.publishPrepareMu.Unlock()
				// Release our own recoverable-root capture pin before sampling
				// active snapshot/reader pins so we do not count ourselves.
				releaseRecoverable()
				if revalErr != nil && !errors.Is(revalErr, ErrRecoverableRootSetStale) {
					return stats, revalErr
				}
				minPinnedSeq := db.MinPinnedSnapshotCommitSeq()
				hasHistoricalReaderPin := minPinnedSeq == 0 || minPinnedSeq < verifiedCommitSeq
				if revalErr == nil && !hasHistoricalReaderPin {
					recordIfRetiredRemote := func(id uint32) {
						if _, isRemote := remoteFiles[id]; !isRemote {
							return
						}
						if _, stillRef := referencedAfter[id]; stillRef {
							return
						}
						if _, stillRec := recoverableReferenced[id]; stillRec {
							return
						}
						if _, pending := pendingAppendIDs[id]; pending {
							return
						}
						stats.RetiredRemoteSegmentIDs = append(stats.RetiredRemoteSegmentIDs, id)
					}
					if restrictSource {
						if restrictSingleID {
							recordIfRetiredRemote(singleSourceID)
						} else {
							for id := range sourceIDs {
								recordIfRetiredRemote(id)
							}
						}
					} else {
						for id := range remoteFiles {
							recordIfRetiredRemote(id)
						}
					}
					if len(stats.RetiredRemoteSegmentIDs) > 0 {
						sort.Slice(stats.RetiredRemoteSegmentIDs, func(i, j int) bool {
							return stats.RetiredRemoteSegmentIDs[i] < stats.RetiredRemoteSegmentIDs[j]
						})
						stats.RetiredRemoteSegmentPaths = make([]string, len(stats.RetiredRemoteSegmentIDs))
						for i, id := range stats.RetiredRemoteSegmentIDs {
							if f := remoteFiles[id]; f != nil {
								if rel, relErr := durableDiagnosticPathV1(db.dir, f.Path); relErr == nil {
									stats.RetiredRemoteSegmentPaths[i] = rel
								} else {
									stats.RetiredRemoteSegmentPaths[i] = filepath.ToSlash(f.Path)
								}
							}
						}
					}
				}
			}
		}
	}
	var protectedPaths map[string]struct{}
	if len(opts.ProtectedPaths) > 0 {
		protectedPaths = make(map[string]struct{}, len(opts.ProtectedPaths))
		for _, path := range opts.ProtectedPaths {
			if path == "" {
				continue
			}
			protectedPaths[path] = struct{}{}
		}
	}
	var (
		protectedIDs map[uint32]struct{}
		activeIDs    map[uint32]struct{}
	)
	// Enable active-segment skip whenever callers provide explicit protected
	// scope, and also for internal unlocked rewrite flows where concurrent
	// writers may append pointers after the index reachability scan.
	allowActiveSkip := !lockMaintenance || len(opts.ProtectedPaths) > 0 || len(opts.SourceFileIDs) > 0 || len(opts.SourceChunks) > 0 || precomputedAuditUsed
	{
		currentSet := db.valueLogManager.CurrentSetNoRefresh()
		if currentSet != nil {
			if len(protectedPaths) > 0 {
				if allowActiveSkip {
					activeIDs = recentValueLogIDsForProtectedPaths(currentSet, valueLogKeepRecentSegmentsPerLane, opts.ProtectedPaths)
					if len(activeIDs) == 0 {
						activeIDs = currentValueLogIDs(currentSet)
					}
				}
				protectedIDs = make(map[uint32]struct{})
				for id, f := range currentSet.Files {
					if f == nil || f.Path == "" {
						continue
					}
					if _, ok := protectedPaths[f.Path]; ok {
						protectedIDs[id] = struct{}{}
					}
				}
			} else if allowActiveSkip {
				activeIDs = currentValueLogIDs(currentSet)
			}
			_ = db.valueLogManager.Release(currentSet)
		}
	}
	retirementCandidates := make([]uint32, 0, len(oldValueIDs)+len(newValueIDs))
	var writableForRetire map[uint32]struct{}
	var reservedForRetire []uint32
	if allowActiveSkip && db.valueLogManager != nil {
		writableForRetire = db.currentWritableFileIDSet()
		reservedForRetire = db.valueLogManager.ReservedRewriteLanes()
	}
	addRetirementCandidate := func(id uint32, existedBefore bool) {
		// Remote segments are immutable external storage and must NEVER be
		// marked zombie or passed to local deletion/os.Remove.
		if _, isRemote := remoteFiles[id]; isRemote {
			return
		}
		if _, ok := referencedAfter[id]; ok {
			return
		}
		if _, ok := protectedIDs[id]; ok {
			return
		}
		// When active-segment skipping is enabled, avoid marking currently
		// active pre-existing segments zombie. Concurrent writers may still be
		// appending records whose pointers are not yet visible in the backend
		// index. Sealed (non-writable) rewrite-lane sources are allowed through
		// observed-source GC revalidation so coalesced singleton spill lanes
		// can be reclaimed.
		if existedBefore && allowActiveSkip {
			if _, ok := activeIDs[id]; ok {
				allowSealedRewriteSource := false
				if writableForRetire != nil {
					if segLane, _ := valuelog.DecodeFileID(id); isCoalesceableRewriteLane(segLane, reservedForRetire) {
						if _, isWritable := writableForRetire[id]; !isWritable {
							allowSealedRewriteSource = true
						}
					}
				}
				if !allowSealedRewriteSource {
					return
				}
			}
		}
		retirementCandidates = append(retirementCandidates, id)
	}
	for id := range oldValueIDs {
		addRetirementCandidate(id, true)
	}
	for _, id := range newValueIDs {
		if _, existed := oldValueIDs[id]; existed {
			continue
		}
		addRetirementCandidate(id, false)
	}
	if len(retirementCandidates) > 0 {
		// Source retirement is delegated to the same recoverable-root capability
		// used by standalone GC. The rewrite's visible-root scan is only an
		// optimization; GC rechecks every selectable durable/pending root and
		// revalidates immediately before zombie mutation.
		if _, err := db.valueLogGC(context.WithoutCancel(ctx), ValueLogGCOptions{
			ProtectedPaths:                   opts.ProtectedPaths,
			ObservedSourceFileIDs:            retirementCandidates,
			ObservedSourceAssumeUnreferenced: true,
			ObservedSourceReclaimActive:      true,
		}, false); err != nil {
			if !errors.Is(err, ErrRecoverableRootSetStale) {
				return stats, err
			}
			stats.SourceSegmentsRetainedRecoverableRootStale = len(retirementCandidates)
			currentSet := db.valueLogManager.CurrentSetNoRefresh()
			for _, id := range retirementCandidates {
				if currentSet != nil {
					stats.SourceBytesRetainedRecoverableRootStale += fileSize(currentSet.Files[id])
				}
			}
			if currentSet != nil {
				_ = db.valueLogManager.Release(currentSet)
			}
			// Pointer swaps are already committed. Publish the non-destructive
			// manager topology and leave every stale candidate intact for a later
			// maintenance pass.
			if err := db.publishValueLogSetNoRefresh(); err != nil {
				return stats, err
			}
		}
	} else if err := db.publishValueLogSetNoRefresh(); err != nil {
		return stats, err
	}
	postSet := db.valueLogManager.CurrentSetNoRefresh()
	var healthSet *valuelog.Set
	if postSet != nil {
		healthSet = &valuelog.Set{Files: db.valueOnlyValueLogFiles(postSet.Files)}
	}
	createdIDs := make(map[uint32]struct{}, len(newValueIDs))
	for _, id := range newValueIDs {
		createdIDs[id] = struct{}{}
	}
	var invalidatedIDs map[uint32]struct{}
	if stats.RecordsCopied > 0 {
		if sourceSegmentCount > 0 {
			if len(stats.SourceFileIDsStillReferenced) > 0 {
				invalidatedIDs = make(map[uint32]struct{}, len(stats.SourceFileIDsStillReferenced))
				for _, id := range stats.SourceFileIDsStillReferenced {
					invalidatedIDs[id] = struct{}{}
				}
			}
		} else {
			invalidatedIDs = oldValueIDs
		}
	}
	healthErr := updateValueLogHealthAfterOnlineRewrite(db.dir, oldValueIDs, createdIDs, invalidatedIDs, referencedAfter, healthSet)
	var segmentsAfter int
	var bytesAfter int64
	if postSet != nil {
		segmentsAfter, bytesAfter = valueLogSegmentStatsFromFiles(db.valueOnlyValueLogFiles(postSet.Files))
		// This set pins leaf segments as well as value segments. Release it
		// before leaf GC so the rewrite cannot delay its own physical cleanup.
		_ = db.valueLogManager.Release(postSet)
	}
	if healthErr != nil {
		return stats, healthErr
	}
	if db.indexOuterLeavesInValueLog && stats.RecordsCopied > 0 {
		_, cleanupErr := db.leafGenerationGC(context.WithoutCancel(ctx), LeafGenerationGCOptions{
			ProtectedRootIDs:       db.valueLogRewriteLeafGenerationProtectedRootIDs(opts),
			ProtectedSystemRootIDs: db.valueLogRewriteLeafGenerationProtectedSystemRootIDs(opts),
		}, false)
		if err := finishValueLogRewriteLeafGenerationCleanup(&stats, cleanupErr); err != nil {
			return stats, err
		}
	}

	if postSet != nil {
		stats.SegmentsAfter, stats.BytesAfter = segmentsAfter, bytesAfter
	} else {
		afterSegs, afterBytes, err := db.valueLogSegmentStatsValueOnly(db.dir)
		if err != nil {
			return stats, err
		}
		stats.SegmentsAfter = afterSegs
		stats.BytesAfter = afterBytes
	}
	if canceledErr != nil {
		return stats, canceledErr
	}
	return stats, nil
}

func finishValueLogRewriteLeafGenerationCleanup(stats *ValueLogRewriteStats, err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrRecoverableRootSetStale) {
		return err
	}
	if stats != nil {
		stats.LeafGenerationCleanupRetainedRecoverableRootStale = true
	}
	return nil
}

func (db *DB) valueLogRewriteLeafGenerationProtectedRootIDs(opts ValueLogRewriteOnlineOptions) []uint64 {
	var out []uint64
	out = appendCompactStorageProtectedRootIDs(out, opts.LeafGenerationProtectedRootIDs)
	out = appendCompactStorageProtectedRootIDs(out, db.protectedLeafGenerationRootIDsFromLeafPageLog())
	return out
}

func (db *DB) valueLogRewriteLeafGenerationProtectedSystemRootIDs(opts ValueLogRewriteOnlineOptions) []uint64 {
	var out []uint64
	out = appendCompactStorageProtectedRootIDs(out, opts.LeafGenerationProtectedSystemRootIDs)
	out = appendCompactStorageProtectedRootIDs(out, db.protectedLeafGenerationSystemRootIDsFromLeafPageLog())
	return out
}

func scanRewriteRIDStartContext(ctx context.Context, segments []logSegment) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if reflect.ValueOf(rewriteRIDStartScanner).Pointer() == reflect.ValueOf(nextRewriteRIDStart).Pointer() {
		return nextRewriteRIDStartContext(ctx, segments)
	}
	return rewriteRIDStartScanner(segments)
}

func nextRewriteRIDStart(segments []logSegment) (uint64, error) {
	return nextRewriteRIDStartContext(context.Background(), segments)
}

func nextRewriteRIDStartContext(ctx context.Context, segments []logSegment) (uint64, error) {
	vSegs := make([]valuelog.RIDWatermarkSegment, 0, len(segments))
	for _, segment := range segments {
		if !segment.valueLog {
			continue
		}
		vSegs = append(vSegs, valuelog.RIDWatermarkSegment{
			Path:   segment.path,
			FileID: segment.fileID,
		})
	}
	maxRID, _, err := valuelog.ScanSegmentsMaxRIDContext(ctx, vSegs)
	if err != nil {
		return 0, err
	}
	if maxRID == ^uint64(0) {
		return 0, fmt.Errorf("value-log rid space exhausted")
	}
	return maxRID + 1, nil
}
func nextRewriteRIDStartFromSet(set *valuelog.Set) (uint64, error) {
	if set == nil || len(set.Files) == 0 {
		return 1, nil
	}
	maxRID := uint64(0)
	for _, file := range set.Files {
		segMaxRID, err := scanValueLogFileMaxRID(file)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return 0, err
		}
		if segMaxRID > maxRID {
			maxRID = segMaxRID
		}
	}
	if maxRID == ^uint64(0) {
		return 0, fmt.Errorf("value-log rid space exhausted")
	}
	return maxRID + 1, nil
}

func scanValueLogFileMaxRID(seg *valuelog.File) (uint64, error) {
	if seg == nil {
		return 0, nil
	}
	const ridScanReaderBufferSize = 64 << 10
	var (
		reader *valuelog.Reader
		err    error
	)
	if seg.File != nil {
		reader = valuelog.NewReaderFromFileWithBufferSize(seg.File, seg.ID, ridScanReaderBufferSize)
	}
	if reader == nil {
		path := seg.Path
		if path == "" && seg.File != nil {
			path = seg.File.Name()
		}
		if path == "" {
			return 0, nil
		}
		reader, err = valuelog.NewReaderWithBufferSize(path, seg.ID, ridScanReaderBufferSize)
		if err != nil {
			return 0, err
		}
	}
	defer func() { _ = reader.Close() }()

	reader.DisableValueDecode()
	maxRID := uint64(0)
	for {
		rid, _, err := reader.ReadNextMeta()
		if err == nil {
			if rid > maxRID {
				maxRID = rid
			}
			continue
		}
		if errors.Is(err, io.EOF) || isTruncatedLogError(err) {
			break
		}
		return 0, err
	}
	return maxRID, nil
}

func valueLogRewriteCollectionRootDescriptorAliasMap(descriptors []vacuumCollectionRootDescriptor) map[uint64][][]byte {
	if len(descriptors) == 0 {
		return nil
	}
	aliasesByRoot := make(map[uint64][][]byte)
	for _, descriptor := range descriptors {
		if descriptor.rootID != 0 {
			aliasesByRoot[descriptor.rootID] = append(aliasesByRoot[descriptor.rootID], append([]byte(nil), descriptor.key...))
		}
	}
	return aliasesByRoot
}

func cloneCollectionRootDescriptorAliases(aliases [][]byte) [][]byte {
	if len(aliases) == 0 {
		return nil
	}
	out := make([][]byte, 0, len(aliases))
	for _, alias := range aliases {
		out = append(out, append([]byte(nil), alias...))
	}
	return out
}

func (db *DB) applyRewriteSwapBatch(swaps []rewriteSwap, sync bool) error {
	return db.applyRewriteSwapBatchWithOwner(swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchWithOwner(swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) error {
	if len(swaps) == 0 {
		return nil
	}
	for attempt := 0; attempt < optimisticWriteMaxAttempts; attempt++ {
		committed, err := db.applyRewriteSwapBatchOptimisticWithOwner(swaps, sync, owner)
		if err != nil {
			return err
		}
		if committed {
			return nil
		}
	}
	return db.applyRewriteSwapBatchSerializedWithOwner(swaps, sync, owner)
}

func (db *DB) applyRewriteSwapBatchToMaintenanceRoot(root maintenanceRoot, collectionState *collectionRewriteRootState, swaps []rewriteSwap, sync bool) error {
	return db.applyRewriteSwapBatchToMaintenanceRootWithOwner(root, collectionState, swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchToMaintenanceRootWithOwner(root maintenanceRoot, collectionState *collectionRewriteRootState, swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) error {
	switch root.kind {
	case maintenanceRootUser:
		return db.applyRewriteSwapBatchWithOwner(swaps, sync, owner)
	case maintenanceRootSystem:
		return db.applyRewriteSwapBatchToSystemRootWithOwner(swaps, sync, owner)
	case maintenanceRootCollection:
		return db.applyRewriteSwapBatchToCollectionRootWithOwner(collectionState, swaps, sync, owner)
	default:
		return fmt.Errorf("vlog-rewrite: unknown maintenance root kind %d", root.kind)
	}
}

func (db *DB) applyRewriteSwapBatchToSystemRoot(swaps []rewriteSwap, sync bool) (retErr error) {
	return db.applyRewriteSwapBatchToSystemRootWithOwner(swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchToSystemRootWithOwner(swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) (retErr error) {
	if len(swaps) == 0 {
		return nil
	}
	db.writeMu.Lock()
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()

	if db.readOnly {
		return ErrReadOnly
	}
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	// Drain any predecessor still installing visible state under
	// durablePublishMu after releasing writeMu. Run after
	// checkWriteAdmissionLocked so online vacuum cutover cannot deadlock.
	db.durablePublishMu.Lock()
	db.durablePublishMu.Unlock()
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	idx := db.idx.Load()
	if idx == nil {
		return fmt.Errorf("vlog-rewrite: system root: missing index")
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	state := db.state.Load()
	db.acquireStateValueLogSetLocked(state)
	userRoot := db.meta.UserRootPageID
	systemRoot := db.meta.SystemRootPageID
	systemEpoch := db.systemRootPublishEpoch.Load()
	baseSeq := db.meta.CommitSeq
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("rewrite-system", state)
	if state == nil {
		return fmt.Errorf("vlog-rewrite: system root: missing backend state")
	}
	if systemRoot == 0 {
		return nil
	}

	systemOpts := systemRootOrderedPublishOptions(db)
	trackValueLogRefDelta := db.canTrackRewriteValueLogRefDelta(baseSeq, systemOpts.outerLeavesInValueLog)
	if trackValueLogRefDelta {
		shared, err := db.rewriteRootSharedWithOtherMaintenanceRoot(idx, state, userRoot, systemRoot, systemEpoch, systemRoot, false, true, nil)
		if err != nil {
			return err
		}
		if shared {
			trackValueLogRefDelta = false
		}
	}
	tracker := newAllocTracker(idx.allocator)
	newSystemRoot, retired, metrics, touched, vlogRefDelta, changed, err := db.applyRewriteSwapsToRootLocked(idx, state, systemRoot, systemOpts, tracker, swaps, trackValueLogRefDelta)
	if err != nil {
		if freeErr := tracker.FreeAll(); freeErr != nil {
			return errors.Join(err, freeErr)
		}
		return err
	}
	if !changed {
		return nil
	}
	defer func() {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
	}()
	if vlogRefDelta != nil {
		if !systemOpts.outerLeavesInValueLog && db.indexSystemLeavesInPager {
			vlogRefDelta.setExactNoopLeafPtrs(idx.id, systemRoot, newSystemRoot)
		}
		if vlogRefDelta.leafPtrsExact {
			vlogRefDelta.leafPtrsOrderedGroupVerified = true
		}
	}
	if err := db.prepareRewriteOuterLeafDependencyReuse(vlogRefDelta, systemOpts.outerLeavesInValueLog || db.indexOuterLeavesInValueLog); err != nil {
		if freeErr := tracker.FreeAll(); freeErr != nil {
			return errors.Join(err, freeErr)
		}
		return err
	}
	post, err := db.finalizeCommitReleasingRootSerialization(
		userRoot, newSystemRoot, retired, sync, metrics, touched,
		systemOpts.outerLeavesInValueLog, vlogRefDelta, nil, nil, finalizeCommitOptions{
			maintenanceCommit: true,
			privateCOWRewrite: newPrivateCOWRewriteFinalization(owner, nil),
		},
		baseSeq,
		func() {
			db.writeMu.Unlock()
			writeLocked = false
		},
		nil,
	)
	if err != nil {
		return err
	}
	vlogRefDelta = nil
	db.finalizeCommitPostWork(post)
	db.clearLeafGenerationReachabilityCaches()
	return nil
}

func (db *DB) applyRewriteSwapBatchToCollectionRoot(target *collectionRewriteRootState, swaps []rewriteSwap, sync bool) (retErr error) {
	return db.applyRewriteSwapBatchToCollectionRootWithOwner(target, swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchToCollectionRootWithOwner(target *collectionRewriteRootState, swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) (retErr error) {
	if len(swaps) == 0 {
		return nil
	}
	if target == nil || len(target.descriptorKey) == 0 {
		return errors.New("vlog-rewrite: missing collection root descriptor key")
	}

	db.writeMu.Lock()
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()

	if db.readOnly {
		return ErrReadOnly
	}
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	// Drain any predecessor still installing visible state under
	// durablePublishMu after releasing writeMu. Run after
	// checkWriteAdmissionLocked so online vacuum cutover cannot deadlock.
	db.durablePublishMu.Lock()
	db.durablePublishMu.Unlock()
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}
	idx := db.idx.Load()
	if idx == nil {
		return fmt.Errorf("vlog-rewrite: collection root: missing index")
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	state := db.state.Load()
	db.acquireStateValueLogSetLocked(state)
	userRoot := db.meta.UserRootPageID
	systemRoot := db.meta.SystemRootPageID
	systemEpoch := db.systemRootPublishEpoch.Load()
	baseSeq := db.meta.CommitSeq
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("rewrite-collection", state)
	if state == nil {
		return fmt.Errorf("vlog-rewrite: collection root: missing backend state")
	}
	if systemRoot == 0 {
		return nil
	}

	if !target.systemEpochSet || target.systemEpoch != systemEpoch || target.systemRoot != systemRoot || target.rootID == 0 || len(target.descriptorAliases) == 0 {
		reader := newValueReader(state.ValueLogSet)
		collectionRoot, descriptorAliases, ok, err := lookupCollectionRootDescriptorAliases(idx.pager, reader, systemRoot, target.descriptorKey, target.descriptorAliases, target.rootID)
		if err != nil {
			return err
		}
		if !ok {
			if target.rootID != 0 {
				return nil
			}
			return fmt.Errorf("vlog-rewrite: collection root descriptor %q not found", string(target.descriptorKey))
		}
		if collectionRoot == 0 {
			return fmt.Errorf("vlog-rewrite: collection root descriptor %q has empty root", string(target.descriptorKey))
		}
		target.rootID = collectionRoot
		target.descriptorAliases = descriptorAliases
		target.systemRoot = systemRoot
		target.systemEpoch = systemEpoch
		target.systemEpochSet = true
	}
	collectionRoot := target.rootID
	if target.storagePolicy == OrderedRootStorageDefault || target.inspectedRootID != collectionRoot {
		currentStoragePolicy, zeroOuterLeafRefs, err := valueLogRewriteInspectCollectionRootStorage(idx.pager, collectionRoot)
		if err != nil {
			return fmt.Errorf("vlog-rewrite: inspect current collection root %q storage: %w", string(target.descriptorKey), err)
		}
		target.storagePolicy = currentStoragePolicy
		target.zeroOuterLeafRefs = zeroOuterLeafRefs
		target.zeroOuterLeafRefsKnown = true
		target.inspectedRootID = collectionRoot
	}
	rootOpts, err := db.orderedRootPublishOptionsForPolicy(target.storagePolicy)
	if err != nil {
		return err
	}
	trackValueLogRefDelta := db.canTrackRewriteValueLogRefDelta(baseSeq, rootOpts.outerLeavesInValueLog)
	if trackValueLogRefDelta {
		shared, err := db.rewriteRootSharedWithOtherMaintenanceRoot(idx, state, userRoot, systemRoot, systemEpoch, collectionRoot, false, false, target.descriptorAliases)
		if err != nil {
			return err
		}
		if shared {
			trackValueLogRefDelta = false
		}
	}
	tracker := newAllocTracker(idx.allocator)
	freeTrackedOnErr := func(err error) error {
		if freeErr := tracker.FreeAll(); freeErr != nil {
			return errors.Join(err, freeErr)
		}
		return err
	}
	newCollectionRoot, retired, metrics, touched, vlogRefDelta, changed, err := db.applyRewriteSwapsToRootLocked(idx, state, collectionRoot, rootOpts, tracker, swaps, trackValueLogRefDelta)
	if err != nil {
		return freeTrackedOnErr(err)
	}
	if !changed {
		return nil
	}
	defer func() {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
	}()
	if newCollectionRoot == collectionRoot {
		if err := db.prepareRewriteOuterLeafDependencyReuse(vlogRefDelta, rootOpts.outerLeavesInValueLog || db.indexOuterLeavesInValueLog); err != nil {
			return freeTrackedOnErr(err)
		}
		post, err := db.finalizeCommitReleasingRootSerialization(
			userRoot, systemRoot, retired, sync, metrics, touched,
			rootOpts.outerLeavesInValueLog, vlogRefDelta, nil, nil, finalizeCommitOptions{
				maintenanceCommit: true,
				privateCOWRewrite: newPrivateCOWRewriteFinalization(owner, nil),
			},
			baseSeq,
			func() {
				db.writeMu.Unlock()
				writeLocked = false
			},
			nil,
		)
		if err != nil {
			return err
		}
		vlogRefDelta = nil
		db.finalizeCommitPostWork(post)
		db.clearLeafGenerationReachabilityCaches()
		return nil
	}

	if vlogRefDelta != nil && systemRoot != 0 {
		if err := subtractReplacedSystemDescriptorPointers(idx, state, systemRoot, target.descriptorAliases, vlogRefDelta); err != nil {
			return freeTrackedOnErr(err)
		}
	}

	systemDelta, err := buildCollectionRootDescriptorUpdateDelta(idx, state, systemRoot, collectionRoot, newCollectionRoot, target.descriptorAliases)
	if err != nil {
		return freeTrackedOnErr(err)
	}
	systemDelta.Freeze()
	systemIter := systemDelta.NewIterator(nil, nil)
	systemOpts := systemRootOrderedPublishOptions(db)
	if vlogRefDelta != nil && !rootOpts.outerLeavesInValueLog && db.indexOuterLeavesInValueLog {
		if !target.zeroOuterLeafRefsKnown {
			if _, zeroOuter, inspectErr := valueLogRewriteInspectCollectionRootStorageNoHook(idx.pager, collectionRoot); inspectErr == nil {
				target.zeroOuterLeafRefs = zeroOuter
				target.zeroOuterLeafRefsKnown = true
			}
		}
		if target.zeroOuterLeafRefsKnown && target.zeroOuterLeafRefs {
			vlogRefDelta.setExactNoopLeafPtrs(idx.id, collectionRoot, newCollectionRoot)
		}
	}
	trackSysLeafPtrs := vlogRefDelta != nil && vlogRefDelta.leafPtrsExact && systemOpts.outerLeavesInValueLog
	newSystemRoot, systemRetired, systemMetrics, systemTouched, systemRefDelta, err := db.publishOrderedRootDeltaIteratorWithValueLogRefsAndAllocator(systemRoot, systemIter, systemOpts, 0, trackSysLeafPtrs, false, tracker)
	if err != nil {
		if systemRefDelta != nil {
			releaseValueLogRefDelta(systemRefDelta)
		}
		return freeTrackedOnErr(err)
	}
	if vlogRefDelta != nil && vlogRefDelta.leafPtrsExact {
		if trackSysLeafPtrs {
			if systemRefDelta != nil && systemRefDelta.leafPtrsExact && systemRefDelta.leafRawIndexID == vlogRefDelta.leafRawIndexID {
				vlogRefDelta.leafPtrsMultiRoot = true
				vlogRefDelta.leafPtrsOrderedGroupVerified = true
				vlogRefDelta.leafAddedPtrs = append(vlogRefDelta.leafAddedPtrs, systemRefDelta.leafAddedPtrs...)
				vlogRefDelta.leafRetiredPtrs = append(vlogRefDelta.leafRetiredPtrs, systemRefDelta.leafRetiredPtrs...)
			} else {
				vlogRefDelta.leafPtrsExact = false
				vlogRefDelta.leafAddedPtrs = vlogRefDelta.leafAddedPtrs[:0]
				vlogRefDelta.leafRetiredPtrs = vlogRefDelta.leafRetiredPtrs[:0]
			}
		} else if !systemOpts.outerLeavesInValueLog && db.indexSystemLeavesInPager {
			vlogRefDelta.leafPtrsMultiRoot = true
			vlogRefDelta.leafPtrsOrderedGroupVerified = true
		}
	}
	if systemRefDelta != nil {
		releaseValueLogRefDelta(systemRefDelta)
	}
	touched = append(touched, systemTouched...)
	retired = append(retired, systemRetired...)
	mergeOrderedRootPublishMetrics(&metrics, systemMetrics)
	forceValueLogRefresh := rootOpts.outerLeavesInValueLog || systemOpts.outerLeavesInValueLog
	if err := db.prepareRewriteOuterLeafDependencyReuse(vlogRefDelta, forceValueLogRefresh || db.indexOuterLeavesInValueLog); err != nil {
		return freeTrackedOnErr(err)
	}
	post, err := db.finalizeCommitReleasingRootSerialization(
		userRoot, newSystemRoot, retired, sync, metrics, touched,
		forceValueLogRefresh, vlogRefDelta, nil, nil, finalizeCommitOptions{
			maintenanceCommit:    true,
			privateCOWRewrite:    newPrivateCOWRewriteFinalization(owner, nil),
			physicalRootRewrites: map[uint64]uint64{collectionRoot: newCollectionRoot},
		},
		baseSeq,
		func() {
			db.writeMu.Unlock()
			writeLocked = false
		},
		nil,
	)
	if err != nil {
		return err
	}
	vlogRefDelta = nil
	db.finalizeCommitPostWork(post)
	target.rootID = newCollectionRoot
	target.inspectedRootID = newCollectionRoot
	target.systemRoot = newSystemRoot
	if newSystemRoot != systemRoot {
		db.mu.RLock()
		curIdx := db.idx.Load()
		curSysRoot := db.meta.SystemRootPageID
		curSysEpoch := db.systemRootPublishEpoch.Load()
		db.mu.RUnlock()
		if curIdx == idx && curSysRoot == newSystemRoot && curSysEpoch == systemEpoch+1 {
			if trackValueLogRefDelta {
				db.advanceCollectionDescriptorAliasIndex(idx.id, systemRoot, systemEpoch, newSystemRoot, curSysEpoch, collectionRoot, newCollectionRoot, target.descriptorAliases)
			}
			target.systemEpoch = curSysEpoch
			target.systemEpochSet = true
		} else {
			target.systemEpochSet = false
		}
	}
	db.clearLeafGenerationReachabilityCaches()
	return nil
}

func (db *DB) applyRewriteSwapsToRootLocked(idx *indexGen, state *DBState, rootID uint64, opts orderedRootPublishOptions, alloc zipper.PageAllocator, swaps []rewriteSwap, trackValueLogRefDelta bool) (uint64, []uint64, adaptive.Metrics, []uint32, *valueLogRefDelta, bool, error) {
	var metrics adaptive.Metrics
	if len(swaps) == 0 || rootID == 0 {
		return rootID, nil, metrics, nil, nil, false, nil
	}
	if alloc == nil {
		alloc = idx.allocator
	}
	tr := tree.New(idx.pager, newValueReader(state.ValueLogSet), rootID)
	b := batch.Acquire(db.valueLogManager, db.InlineThreshold())
	defer batch.Release(b)
	b.Reserve(len(swaps))
	vlogRefDelta, err := collectRewriteSwapPointerMatches(tr, b, swaps, trackValueLogRefDelta)
	if err != nil {
		return rootID, nil, metrics, nil, nil, false, err
	}
	if len(b.SortedEntries()) == 0 {
		releaseValueLogRefDelta(vlogRefDelta)
		return rootID, nil, metrics, nil, nil, false, nil
	}
	noteRewriteSwapTouchedSegments(b, swaps)
	touched := append([]uint32(nil), b.TouchedValueLogSegments()...)
	rootZipper, err := db.orderedRootRewriteZipperForOptionsWithAllocator(idx, opts, alloc, state)
	if err != nil {
		releaseValueLogRefDelta(vlogRefDelta)
		return rootID, nil, metrics, nil, nil, false, err
	}
	applyRes, err := rootZipper.ApplyWithOptions(rootID, b, zipper.ApplyOptions{
		CollectOldPointerRefs: vlogRefDelta != nil && opts.outerLeavesInValueLog,
	})
	if err != nil {
		releaseValueLogRefDelta(vlogRefDelta)
		return rootID, nil, metrics, nil, nil, false, err
	}
	if vlogRefDelta != nil && opts.outerLeavesInValueLog {
		ok, err := recordRewriteAppliedRawLeafPositives(rootZipper, &applyRes, idx.id, rootID, applyRes.RootID, vlogRefDelta)
		if err != nil {
			releaseValueLogRefDelta(vlogRefDelta)
			return rootID, nil, metrics, nil, nil, false, err
		}
		if !ok {
			releaseValueLogRefDelta(vlogRefDelta)
			vlogRefDelta = nil
		}
	}
	return applyRes.RootID, applyRes.PendingRetiredPages, applyRes.Metrics, touched, vlogRefDelta, true, nil
}

func (db *DB) canTrackRewriteValueLogRefDelta(baseSeq uint64, outerLeavesInValueLog bool) bool {
	if db == nil {
		return false
	}
	if db.valueLogRefTracker != nil && db.canTrackValueLogRefs(baseSeq) {
		return true
	}
	if l := db.existingLeafGenerationLedger(); l != nil {
		if l.seedScanActive.Load() > 0 {
			return true
		}
		l.mu.RLock()
		active := l.valid
		l.mu.RUnlock()
		if active {
			return true
		}
	}
	if l := db.existingValueLogSegmentLedger(); l != nil {
		if l.seedScanActive.Load() > 0 || l.isValid() {
			return true
		}
	}
	return false
}

func (db *DB) prepareRewriteOuterLeafDependencyReuse(delta *valueLogRefDelta, outerLeavesTouched bool) error {
	if db == nil || delta == nil || !outerLeavesTouched {
		return nil
	}
	delta.outerLeafDependencyReuse = true
	return addOuterLeafSegmentsToValueLogRefDelta(db.leafPageLog, delta)
}

func recordRewriteAppliedRawLeafPositives(z *zipper.Zipper, res *zipper.ApplyResult, indexID, oldRoot, newRoot uint64, delta *valueLogRefDelta) (bool, error) {
	if z == nil || res == nil || delta == nil {
		return false, nil
	}
	ok, err := z.RawLeafReferenceDelta(res, oldRoot, newRoot, func(fileID uint32, change int64) error {
		if change > 0 && fileID != 0 {
			delta.addPositive(fileID, change)
		}
		return nil
	})
	if err != nil || !ok {
		return ok, err
	}
	if indexID != 0 {
		if added, retired, ptrsExact := z.RawLeafReferencePtrs(res, oldRoot, newRoot); ptrsExact {
			delta.setExactLeafPtrs(indexID, oldRoot, newRoot, added, retired)
		}
	}
	return true, nil
}

func buildCollectionRootDescriptorUpdateDelta(idx *indexGen, state *DBState, systemRoot, oldRootID, newRootID uint64, aliasKeys [][]byte) (*memtable.AppendOnly, error) {
	encodedRoot := encodeCollectionRootDescriptorRootID(newRootID)
	systemDelta := memtable.NewAppendOnlyWithEntryCapacity(len(aliasKeys))
	var sysTree *tree.Tree
	for i, aliasKey := range aliasKeys {
		if len(aliasKey) == 0 {
			continue
		}
		dup := false
		for j := 0; j < i; j++ {
			if bytes.Equal(aliasKeys[j], aliasKey) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		if !bytes.HasPrefix(aliasKey, vacuumCollectionRootOverlayDescriptorPrefixBytes) {
			systemDelta.Set(aliasKey, encodedRoot)
			continue
		}
		if idx == nil || idx.pager == nil || state == nil || systemRoot == 0 {
			return nil, fmt.Errorf("vlog-rewrite: missing system tree for overlay descriptor %q", string(aliasKey))
		}
		if sysTree == nil {
			sysTree = tree.New(idx.pager, newValueReader(state.ValueLogSet), systemRoot)
		}
		val, err := sysTree.Get(aliasKey)
		if err != nil {
			return nil, fmt.Errorf("vlog-rewrite: read overlay descriptor %q: %w", string(aliasKey), err)
		}
		rootIDs, err := decodeCollectionRootDescriptorRootIDs(aliasKey, val, true)
		if err != nil {
			return nil, err
		}
		replaced := false
		for idxPos, id := range rootIDs {
			if id == oldRootID {
				rootIDs[idxPos] = newRootID
				replaced = true
			}
		}
		if !replaced {
			return nil, fmt.Errorf("vlog-rewrite: overlay descriptor %q no longer references root %d", string(aliasKey), oldRootID)
		}
		systemDelta.Set(aliasKey, encodeCollectionRootDescriptorRootIDs(rootIDs))
	}
	return systemDelta, nil
}

type collectionDescriptorAliasIndex struct {
	indexID       uint64
	systemRoot    uint64
	publishEpoch  uint64
	keysByRoot    map[uint64][][]byte
	multiRootKeys map[string]struct{}
}

var valueLogRewriteAliasIndexBuildHook struct {
	mu sync.Mutex
	fn func(systemRoot uint64)
}

func registerValueLogRewriteAliasIndexBuildHook(hook func(systemRoot uint64)) func() {
	valueLogRewriteAliasIndexBuildHook.mu.Lock()
	prev := valueLogRewriteAliasIndexBuildHook.fn
	valueLogRewriteAliasIndexBuildHook.fn = hook
	valueLogRewriteAliasIndexBuildHook.mu.Unlock()
	return func() {
		valueLogRewriteAliasIndexBuildHook.mu.Lock()
		valueLogRewriteAliasIndexBuildHook.fn = prev
		valueLogRewriteAliasIndexBuildHook.mu.Unlock()
	}
}

func runValueLogRewriteAliasIndexBuildHook(systemRoot uint64) {
	valueLogRewriteAliasIndexBuildHook.mu.Lock()
	hook := valueLogRewriteAliasIndexBuildHook.fn
	valueLogRewriteAliasIndexBuildHook.mu.Unlock()
	if hook != nil {
		hook(systemRoot)
	}
}

func buildCollectionDescriptorAliasIndex(indexID, systemRoot, publishEpoch uint64, descriptors []vacuumCollectionRootDescriptor) *collectionDescriptorAliasIndex {
	keysByRoot := make(map[uint64][][]byte, len(descriptors))
	keyCounts := make(map[string]int, len(descriptors))
	for _, descriptor := range descriptors {
		if descriptor.rootID == 0 {
			continue
		}
		keyCopy := append([]byte(nil), descriptor.key...)
		keysByRoot[descriptor.rootID] = append(keysByRoot[descriptor.rootID], keyCopy)
		keyCounts[string(keyCopy)]++
	}
	var multiRootKeys map[string]struct{}
	for k, n := range keyCounts {
		if n > 1 {
			if multiRootKeys == nil {
				multiRootKeys = make(map[string]struct{})
			}
			multiRootKeys[k] = struct{}{}
		}
	}
	return &collectionDescriptorAliasIndex{
		indexID:       indexID,
		systemRoot:    systemRoot,
		publishEpoch:  publishEpoch,
		keysByRoot:    keysByRoot,
		multiRootKeys: multiRootKeys,
	}
}

func (db *DB) loadOrBuildCollectionDescriptorAliasIndex(idx *indexGen, state *DBState, systemRoot, publishEpoch uint64) (*collectionDescriptorAliasIndex, error) {
	if db == nil || idx == nil || idx.pager == nil || state == nil || systemRoot == 0 {
		return nil, nil
	}
	db.rewritePlanLiveBytesMu.RLock()
	cached := db.rewriteDescriptorAliasCache
	db.rewritePlanLiveBytesMu.RUnlock()
	if cached != nil && cached.indexID == idx.id && cached.systemRoot == systemRoot && cached.publishEpoch == publishEpoch {
		return cached, nil
	}
	runValueLogRewriteAliasIndexBuildHook(systemRoot)
	descriptors, err := vacuumCollectCollectionRootDescriptors(idx.pager, newValueReader(state.ValueLogSet), systemRoot)
	if err != nil {
		return nil, err
	}
	built := buildCollectionDescriptorAliasIndex(idx.id, systemRoot, publishEpoch, descriptors)
	db.rewritePlanLiveBytesMu.Lock()
	db.rewriteDescriptorAliasCache = built
	db.rewritePlanLiveBytesMu.Unlock()
	return built, nil
}

func (db *DB) advanceCollectionDescriptorAliasIndex(indexID, oldSystemRoot, oldPublishEpoch, newSystemRoot, newPublishEpoch, oldRoot, newRoot uint64, movedAliases [][]byte) {
	if db == nil || oldSystemRoot == 0 || newSystemRoot == 0 || oldRoot == 0 || newRoot == 0 || oldRoot == newRoot {
		return
	}
	db.rewritePlanLiveBytesMu.Lock()
	defer db.rewritePlanLiveBytesMu.Unlock()
	cached := db.rewriteDescriptorAliasCache
	if cached == nil || cached.indexID != indexID || cached.systemRoot != oldSystemRoot || cached.publishEpoch != oldPublishEpoch {
		return
	}
	nextKeysByRoot := make(map[uint64][][]byte, len(cached.keysByRoot))
	for rootID, keys := range cached.keysByRoot {
		if rootID == oldRoot {
			continue
		}
		nextKeysByRoot[rootID] = keys
	}
	moved := make([][]byte, 0, len(movedAliases))
	for _, alias := range movedAliases {
		moved = append(moved, append([]byte(nil), alias...))
	}
	nextKeysByRoot[newRoot] = append(nextKeysByRoot[newRoot], moved...)
	db.rewriteDescriptorAliasCache = &collectionDescriptorAliasIndex{
		indexID:       indexID,
		systemRoot:    newSystemRoot,
		publishEpoch:  newPublishEpoch,
		keysByRoot:    nextKeysByRoot,
		multiRootKeys: cached.multiRootKeys,
	}
}

// rewriteRootSharedWithOtherMaintenanceRoot reports whether targetRoot is
// aliased by another maintenance root that will NOT move atomically with this
// rewrite commit, or whether any covered collection descriptor is a multi-root
// overlay descriptor. In either case, incremental vlogRefDelta tracking must
// fail closed.
func (db *DB) rewriteRootSharedWithOtherMaintenanceRoot(idx *indexGen, state *DBState, userRoot, systemRoot, systemEpoch, targetRoot uint64, isUserRoot, isSystemRoot bool, coveredAliases [][]byte) (bool, error) {
	if targetRoot == 0 {
		return false, nil
	}
	if !isUserRoot && targetRoot == userRoot {
		return true, nil
	}
	if !isSystemRoot && targetRoot == systemRoot {
		return true, nil
	}
	if isUserRoot && targetRoot == systemRoot {
		return true, nil
	}
	if systemRoot == 0 || idx == nil || idx.pager == nil || state == nil {
		return false, nil
	}
	aliasIdx, err := db.loadOrBuildCollectionDescriptorAliasIndex(idx, state, systemRoot, systemEpoch)
	if err != nil {
		return false, err
	}
	if aliasIdx == nil {
		return false, nil
	}
	rootKeys := aliasIdx.keysByRoot[targetRoot]
	if isUserRoot || isSystemRoot {
		return len(rootKeys) > 0, nil
	}
	for _, alias := range coveredAliases {
		if _, multi := aliasIdx.multiRootKeys[string(alias)]; multi {
			return true, nil
		}
	}
	for _, key := range rootKeys {
		if _, multi := aliasIdx.multiRootKeys[string(key)]; multi {
			return true, nil
		}
		covered := false
		for _, alias := range coveredAliases {
			if bytes.Equal(alias, key) {
				covered = true
				break
			}
		}
		if !covered {
			return true, nil
		}
	}
	return false, nil
}

func subtractReplacedSystemDescriptorPointers(idx *indexGen, state *DBState, systemRoot uint64, aliasKeys [][]byte, delta *valueLogRefDelta) error {
	if idx == nil || idx.pager == nil || state == nil || systemRoot == 0 || len(aliasKeys) == 0 || delta == nil {
		return nil
	}
	sysTree := tree.New(idx.pager, newValueReader(state.ValueLogSet), systemRoot)
	for i, aliasKey := range aliasKeys {
		if len(aliasKey) == 0 {
			continue
		}
		dup := false
		for j := 0; j < i; j++ {
			if bytes.Equal(aliasKeys[j], aliasKey) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		it := sysTree.IteratorWithOptions(aliasKey, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		if it.Valid() && bytes.Equal(it.UnsafeKey(), aliasKey) {
			_, oldPtr, flags := it.UnsafeEntry()
			if flags&node.FlagPointer != 0 && page.IsValueLogFileID(oldPtr.FileID) {
				delta.addPtr(oldPtr, -1)
			}
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return err
		}
		if err := it.Close(); err != nil {
			return err
		}
	}
	return nil
}

func lookupCollectionRootDescriptorAliases(p *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, key []byte, aliasKeys [][]byte, preferredRoot uint64) (uint64, [][]byte, bool, error) {
	if p == nil {
		return 0, nil, false, errors.New("vlog-rewrite: missing pager")
	}
	if systemRootID == 0 || (len(key) == 0 && len(aliasKeys) == 0) {
		return 0, nil, false, nil
	}
	descriptors, err := vacuumCollectCollectionRootDescriptors(p, reader, systemRootID)
	if err != nil {
		return 0, nil, false, err
	}
	var rootID, firstMatchedRoot uint64
	for _, descriptor := range descriptors {
		if preferredRoot != 0 && descriptor.rootID == preferredRoot {
			rootID = preferredRoot
			break
		}
		if !collectionRootDescriptorKeyMatches(descriptor.key, key, aliasKeys) {
			continue
		}
		if descriptor.rootID == 0 {
			continue
		}
		if firstMatchedRoot == 0 {
			firstMatchedRoot = descriptor.rootID
		}
		if rootID == 0 && bytes.Equal(descriptor.key, key) {
			rootID = descriptor.rootID
		}
	}
	if rootID == 0 {
		if preferredRoot != 0 {
			return 0, nil, false, nil
		}
		rootID = firstMatchedRoot
	}
	if rootID == 0 {
		return 0, nil, false, nil
	}
	aliases := make([][]byte, 0, 1)
	for _, descriptor := range descriptors {
		if descriptor.rootID == rootID {
			aliases = append(aliases, append([]byte(nil), descriptor.key...))
		}
	}
	return rootID, aliases, true, nil
}

func collectionRootDescriptorKeyMatches(got, primary []byte, aliases [][]byte) bool {
	if len(primary) > 0 && bytes.Equal(got, primary) {
		return true
	}
	for _, alias := range aliases {
		if bytes.Equal(got, alias) {
			return true
		}
	}
	return false
}

func (db *DB) applyRewriteSwapBatchOptimistic(swaps []rewriteSwap, sync bool) (committed bool, retErr error) {
	return db.applyRewriteSwapBatchOptimisticWithOwner(swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchOptimisticWithOwner(swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) (committed bool, retErr error) {
	db.writeMu.RLock()
	writeReadLocked := true
	idx := db.idx.Load()
	if idx == nil {
		db.writeMu.RUnlock()
		return false, fmt.Errorf("missing index")
	}

	var vlogSet *valuelog.Set
	db.rootReuseMu.RLock()
	db.mu.RLock()
	rootID := db.meta.UserRootPageID
	baseSysRoot := db.meta.SystemRootPageID
	baseSysEpoch := db.systemRootPublishEpoch.Load()
	baseSeq := db.meta.CommitSeq
	baseLeafGenVersion := db.leafGenerationStateVersion
	state := db.state.Load()
	if state != nil {
		vlogSet = state.ValueLogSet
	}
	regID, registerErr := idx.registry.RegisterWithOwner(baseSeq, lifecycle.PinOwnerVlogRewrite)
	if registerErr == nil {
		db.acquireStateValueLogSetLocked(state)
	}
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	if registerErr != nil {
		db.writeMu.RUnlock()
		return false, registerErr
	}
	defer db.unregisterIndexPin(idx, regID)
	defer func() {
		if writeReadLocked {
			db.writeMu.RUnlock()
		}
	}()
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("rewrite-user-optimistic", state)

	tr := tree.New(idx.pager, vlogSet, rootID)
	b := batch.Acquire(db.valueLogManager, db.InlineThreshold())
	defer batch.Release(b)
	b.Reserve(len(swaps))

	trackValueLogRefDelta := db.canTrackRewriteValueLogRefDelta(baseSeq, db.indexOuterLeavesInValueLog)
	if trackValueLogRefDelta {
		shared, err := db.rewriteRootSharedWithOtherMaintenanceRoot(idx, state, rootID, baseSysRoot, baseSysEpoch, rootID, true, false, nil)
		if err != nil {
			return false, err
		}
		if shared {
			trackValueLogRefDelta = false
		}
	}
	rewriteDelta, err := collectRewriteSwapPointerMatches(tr, b, swaps, trackValueLogRefDelta)
	if err != nil {
		return false, err
	}

	entries := b.SortedEntries()
	if len(entries) == 0 {
		releaseValueLogRefDelta(rewriteDelta)
		return true, nil
	}
	noteRewriteSwapTouchedSegments(b, swaps)
	touchedValueLogSegments := b.TouchedValueLogSegments()

	tracker := newAllocTracker(idx.allocator)
	z := idx.zipper.CloneWithAllocator(tracker)
	z.SetLeafPageReader(db.rewriteLeafPageReaderForState(state))
	applyRes, err := z.ApplyWithOptions(rootID, b, zipper.ApplyOptions{
		CollectOldPointerRefs: trackValueLogRefDelta && db.indexOuterLeavesInValueLog,
	})
	if err != nil {
		freeErr := tracker.FreeAll()
		if freeErr != nil {
			return false, errors.Join(err, freeErr)
		}
		return false, err
	}
	newRoot, retired, metrics := applyRes.RootID, applyRes.PendingRetiredPages, applyRes.Metrics
	var vlogRefDelta *valueLogRefDelta
	if trackValueLogRefDelta {
		vlogRefDelta = rewriteDelta
	}
	defer func() {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
	}()
	if vlogRefDelta != nil && db.indexOuterLeavesInValueLog {
		ok, err := recordRewriteAppliedRawLeafPositives(z, &applyRes, idx.id, rootID, newRoot, vlogRefDelta)
		if err != nil {
			freeErr := tracker.FreeAll()
			if freeErr != nil {
				return false, errors.Join(err, freeErr)
			}
			return false, err
		}
		if !ok {
			releaseValueLogRefDelta(vlogRefDelta)
			vlogRefDelta = nil
		}
	}
	if err := db.prepareRewriteOuterLeafDependencyReuse(vlogRefDelta, db.indexOuterLeavesInValueLog); err != nil {
		freeErr := tracker.FreeAll()
		if freeErr != nil {
			return false, errors.Join(err, freeErr)
		}
		return false, err
	}

	db.writeMu.RUnlock()
	writeReadLocked = false
	if hook := db.testWhileOptimisticPublishPrepareUnlockedHook; hook != nil {
		hook()
	}
	publishPrepareGuard, err := db.prepareFinalizeCommitDurability(sync)
	db.writeMu.RLock()
	writeReadLocked = true
	if err != nil {
		freeErr := tracker.FreeAll()
		if freeErr != nil {
			return false, errors.Join(err, freeErr)
		}
		return false, err
	}
	defer publishPrepareGuard.Release()

	db.commitMu.Lock()
	commitLocked := true
	db.mu.RLock()
	currentRoot := db.meta.UserRootPageID
	currentSeq := db.meta.CommitSeq
	currentLeafGenVersion := db.leafGenerationStateVersion
	sysRoot := db.meta.SystemRootPageID
	db.mu.RUnlock()
	if currentRoot != rootID || currentSeq != baseSeq || currentLeafGenVersion != baseLeafGenVersion {
		db.commitMu.Unlock()
		commitLocked = false
		freeErr := tracker.FreeAll()
		if freeErr != nil {
			return false, freeErr
		}
		return false, nil
	}

	post, err := db.finalizeCommitLockedWithOptions(
		newRoot, sysRoot, retired, sync, metrics, touchedValueLogSegments,
		db.indexOuterLeavesInValueLog, vlogRefDelta, nil, nil,
		finalizeCommitOptions{
			maintenanceCommit:        true,
			privateCOWRewrite:        newPrivateCOWRewriteFinalization(owner, nil),
			skipPrePublishFlush:      true,
			publishPrepareGuard:      publishPrepareGuard,
			expectedBaseCommitSeq:    baseSeq,
			hasExpectedBaseCommitSeq: true,
			recordVacuumMutation: func() {
				db.vacuum.RecordEntries(entries)
			},
			releaseRootSerialization: func() {
				db.commitMu.Unlock()
				commitLocked = false
				db.writeMu.RUnlock()
				writeReadLocked = false
			},
		},
	)
	if commitLocked {
		db.commitMu.Unlock()
	}
	if err != nil {
		if errors.Is(err, errDurableRootCandidateStale) {
			freeErr := tracker.FreeAll()
			if freeErr != nil {
				return false, freeErr
			}
			return false, nil
		}
		return false, err
	}
	vlogRefDelta = nil
	db.invalidateLeafGenerationSubtreeStats(tracker.Pages())
	db.finalizeCommitPostWork(post)
	return true, nil
}

func (db *DB) applyRewriteSwapBatchSerialized(swaps []rewriteSwap, sync bool) (retErr error) {
	return db.applyRewriteSwapBatchSerializedWithOwner(swaps, sync, nil)
}

func (db *DB) applyRewriteSwapBatchSerializedWithOwner(swaps []rewriteSwap, sync bool, owner *transactionowner.Owner) (retErr error) {
	db.writeMu.Lock()
	writeLocked := true
	defer func() {
		if writeLocked {
			db.writeMu.Unlock()
		}
	}()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	// Drain any predecessor still installing visible state under
	// durablePublishMu after releasing writeMu. Run after
	// checkWriteAdmissionLocked so online vacuum cutover cannot deadlock.
	db.durablePublishMu.Lock()
	db.durablePublishMu.Unlock()
	if err := db.publicationPoisonedError(); err != nil {
		return err
	}

	idx := db.idx.Load()
	if idx == nil {
		return fmt.Errorf("missing index")
	}

	var vlogSet *valuelog.Set
	db.rootReuseMu.RLock()
	db.mu.RLock()
	rootID := db.meta.UserRootPageID
	sysRoot := db.meta.SystemRootPageID
	sysEpoch := db.systemRootPublishEpoch.Load()
	baseSeq := db.meta.CommitSeq
	state := db.state.Load()
	if state != nil {
		vlogSet = state.ValueLogSet
	}
	regID, registerErr := idx.registry.RegisterWithOwner(baseSeq, lifecycle.PinOwnerVlogRewrite)
	if registerErr == nil {
		db.acquireStateValueLogSetLocked(state)
	}
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	if registerErr != nil {
		return registerErr
	}
	defer idx.registry.Unregister(regID)
	defer func() { retErr = errors.Join(retErr, db.releaseStateValueLogSet(state)) }()
	db.valueLogStateCaptured("rewrite-user-serialized", state)

	tr := tree.New(idx.pager, vlogSet, rootID)
	b := batch.Acquire(db.valueLogManager, db.InlineThreshold())
	defer batch.Release(b)
	b.Reserve(len(swaps))

	trackValueLogRefDelta := db.canTrackRewriteValueLogRefDelta(baseSeq, db.indexOuterLeavesInValueLog)
	if trackValueLogRefDelta {
		shared, err := db.rewriteRootSharedWithOtherMaintenanceRoot(idx, state, rootID, sysRoot, sysEpoch, rootID, true, false, nil)
		if err != nil {
			return err
		}
		if shared {
			trackValueLogRefDelta = false
		}
	}
	rewriteDelta, err := collectRewriteSwapPointerMatches(tr, b, swaps, trackValueLogRefDelta)
	if err != nil {
		return err
	}

	entries := b.SortedEntries()
	if len(entries) == 0 {
		releaseValueLogRefDelta(rewriteDelta)
		return nil
	}
	noteRewriteSwapTouchedSegments(b, swaps)
	touchedValueLogSegments := b.TouchedValueLogSegments()

	tracker := newAllocTracker(idx.allocator)
	z := idx.zipper.CloneWithAllocator(tracker)
	z.SetLeafPageReader(db.rewriteLeafPageReaderForState(state))
	applyRes, err := z.ApplyWithOptions(rootID, b, zipper.ApplyOptions{
		CollectOldPointerRefs: trackValueLogRefDelta && db.indexOuterLeavesInValueLog,
	})
	if err != nil {
		if freeErr := tracker.FreeAll(); freeErr != nil {
			return errors.Join(err, freeErr)
		}
		return err
	}
	newRoot, retired, metrics := applyRes.RootID, applyRes.PendingRetiredPages, applyRes.Metrics
	var vlogRefDelta *valueLogRefDelta
	if trackValueLogRefDelta {
		vlogRefDelta = rewriteDelta
	}
	defer func() {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
	}()
	if vlogRefDelta != nil && db.indexOuterLeavesInValueLog {
		ok, err := recordRewriteAppliedRawLeafPositives(z, &applyRes, idx.id, rootID, newRoot, vlogRefDelta)
		if err != nil {
			if freeErr := tracker.FreeAll(); freeErr != nil {
				return errors.Join(err, freeErr)
			}
			return err
		}
		if !ok {
			releaseValueLogRefDelta(vlogRefDelta)
			vlogRefDelta = nil
		}
	}
	if err := db.prepareRewriteOuterLeafDependencyReuse(vlogRefDelta, db.indexOuterLeavesInValueLog); err != nil {
		if freeErr := tracker.FreeAll(); freeErr != nil {
			return errors.Join(err, freeErr)
		}
		return err
	}
	post, err := db.finalizeCommitReleasingRootSerialization(
		newRoot, sysRoot, retired, sync, metrics, touchedValueLogSegments,
		db.indexOuterLeavesInValueLog, vlogRefDelta, nil, nil, finalizeCommitOptions{
			maintenanceCommit: true,
			privateCOWRewrite: newPrivateCOWRewriteFinalization(owner, nil),
			recordVacuumMutation: func() {
				db.vacuum.RecordEntries(entries)
			},
		},
		baseSeq,
		func() {
			db.writeMu.Unlock()
			writeLocked = false
		},
		nil,
	)
	if err != nil {
		return err
	}
	vlogRefDelta = nil
	db.finalizeCommitPostWork(post)
	db.clearLeafGenerationReachabilityCaches()
	return nil
}

const rewriteSwapSeekAfterSteps = 16

func collectRewriteSwapPointerMatches(tr *tree.Tree, b *batch.Batch, swaps []rewriteSwap, trackValueLogRefDelta bool) (*valueLogRefDelta, error) {
	if tr == nil || b == nil || len(swaps) == 0 {
		return nil, nil
	}
	if !rewriteSwapsKeySorted(swaps) {
		// Sort in-place to avoid per-batch swap-slice copies on rewrite hot paths.
		sort.Slice(swaps, func(i, j int) bool {
			return bytes.Compare(swaps[i].key, swaps[j].key) < 0
		})
	}

	it := tr.IteratorWithOptions(swaps[0].key, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
	defer func() { _ = it.Close() }()
	var delta *valueLogRefDelta

	for i, swap := range swaps {
		if !it.Valid() {
			break
		}
		steps := 0
		for it.Valid() {
			curr := it.UnsafeKey()
			cmp := bytes.Compare(curr, swap.key)
			if cmp < 0 {
				if steps < rewriteSwapSeekAfterSteps {
					it.Next()
					steps++
					continue
				}
				// Sparse swaps spanning wide key ranges must not linearly scan
				// (and decompress) every intermediate outer-leaf frame while
				// holding db.writeMu.
				it.Seek(swap.key)
				if !it.Valid() {
					break
				}
				cmp = bytes.Compare(it.UnsafeKey(), swap.key)
				if cmp != 0 {
					break
				}
			}
			if cmp > 0 {
				break
			}
			_, ptr, flags, revision := iterator.UnsafeEntryWithRevision(it)
			if flags&node.FlagPointer != 0 && ptr == swap.oldPtr {
				// Rewrite swap batches derive touched segments explicitly and avoid
				// per-entry touched-segment tracking overhead here.
				b.AppendPointerViewNoTouchTrustedSortedWithRevision(swap.key, swap.newPtr, revision)
				if trackValueLogRefDelta && (page.IsValueLogFileID(swap.oldPtr.FileID) || page.IsValueLogFileID(swap.newPtr.FileID)) {
					if delta == nil {
						delta = newValueLogRefDelta()
					}
					if page.IsValueLogFileID(swap.oldPtr.FileID) {
						delta.addPtr(swap.oldPtr, -1)
					}
					if page.IsValueLogFileID(swap.newPtr.FileID) {
						delta.addPtr(swap.newPtr, 1)
					}
				}
			}
			if i+1 < len(swaps) {
				it.Next()
			}
			break
		}
	}
	if err := it.Error(); err != nil {
		releaseValueLogRefDelta(delta)
		return nil, err
	}
	return delta, nil
}

func (db *DB) registerRewriteCreatedValueLogSegments(ids []uint32, previousFileID uint32, hasPrevious bool) (uint32, bool, error) {
	if db == nil || db.valueLogManager == nil {
		return previousFileID, hasPrevious, nil
	}
	for _, id := range ids {
		if hasPrevious && id == previousFileID {
			continue
		}
		path := db.valueLogManager.SegmentPath(id)
		if err := db.valueLogManager.RegisterSegment(path, id); err != nil {
			return previousFileID, hasPrevious, err
		}
		replacingID := uint32(0)
		if hasPrevious {
			replacingID = previousFileID
		}
		if err := db.valueLogManager.PromoteCurrentWritableReplacing(id, replacingID); err != nil {
			return previousFileID, hasPrevious, err
		}
		previousFileID = id
		hasPrevious = true
	}
	return previousFileID, hasPrevious, nil
}

func noteRewriteSwapTouchedSegments(b *batch.Batch, swaps []rewriteSwap) {
	if b == nil || len(swaps) == 0 {
		return
	}
	for _, swap := range swaps {
		b.NoteTouchedValueLogFileID(swap.newPtr.FileID)
	}
}

func captureOfflineRewriteDurableResourcesV1(db *DB, writer *rewriteWriter) (*rootpublication.StableResourceSet, error) {
	if db == nil || db.valueLogManager == nil || writer == nil {
		return nil, fmt.Errorf("%w: offline rewrite resource owner unavailable", rootpublication.ErrUnresolvedResource)
	}
	segments, err := writer.createdSegmentsSnapshot()
	if err != nil {
		return nil, err
	}
	references := make(map[uint32]struct{}, len(segments))
	for _, segment := range segments {
		if segment.path == "" || segment.fileID == 0 {
			return nil, fmt.Errorf("%w: offline rewrite produced an incomplete segment identity", rootpublication.ErrUnresolvedResource)
		}
		if err := db.valueLogManager.RegisterSegment(segment.path, segment.fileID); err != nil {
			return nil, fmt.Errorf("register offline rewrite segment %d: %w", segment.fileID, err)
		}
		references[segment.fileID] = struct{}{}
	}
	return db.captureRegisteredDurableValueLogResourcesV1(references)
}

func rewriteSwapsKeySorted(swaps []rewriteSwap) bool {
	if len(swaps) < 2 {
		return true
	}
	prev := swaps[0].key
	for i := 1; i < len(swaps); i++ {
		if bytes.Compare(prev, swaps[i].key) > 0 {
			return false
		}
		prev = swaps[i].key
	}
	return true
}

// ValueLogRewriteOffline rewrites value-log pointers into new segments and
// swaps index.db to reference the new log. This is an offline operation
// (requires exclusive lock and a clean commitlog).
func ValueLogRewriteOffline(opts Options) (stats ValueLogRewriteStats, retErr error) {
	if opts.Dir == "" {
		return stats, errors.New("db dir required")
	}
	if opts.ValueLog.TemplateMode != template.TemplateOff {
		return stats, fmt.Errorf("%w: offline template rewrite requires dependency-closed rewritten-root publication (#3679)", rootpublication.ErrUnresolvedResource)
	}
	if err := applyFormatConfigForMaintenance(&opts); err != nil {
		return stats, err
	}
	if opts.ChunkSize == 0 {
		opts.ChunkSize = defaultChunkSize
	}
	opts.DisableBackgroundPrune = true
	opts.ReadOnly = true

	lock, err := lockfile.Acquire(filepath.Join(opts.Dir, "LOCK"))
	if err != nil {
		return stats, err
	}
	defer func() {
		if !recoveryCleanupOwnsLockV6(retErr, lock) {
			retErr = errors.Join(retErr, lock.Close())
		}
	}()
	return valueLogRewriteOfflineLocked(opts, lock, 0)
}

func valueLogRewriteOfflineLocked(opts Options, lock *lockfile.Lock, maxGroupedFrameRawBytes int) (stats ValueLogRewriteStats, retErr error) {
	valueLogIdentityPins := rootpublication.NewIdentityPinRegistry()
	defer valueLogIdentityPins.Close()

	if err := recoverIndexSwapWithRegistryV6(opts.Dir, valueLogIdentityPins, lock); err != nil {
		return stats, err
	}
	if err := collectionwal.RequireCleanForOfflineMaintenance(opts.Dir); err != nil {
		return stats, err
	}

	walSegments, err := listWALSegments(opts.Dir)
	if err != nil {
		return stats, err
	}
	for _, seg := range walSegments {
		if seg.valueLog {
			continue
		}
		return stats, fmt.Errorf("vlog-rewrite requires a clean commitlog; found %s", filepath.Base(seg.path))
	}

	segments, err := listValueLogSegments(opts.Dir)
	if err != nil {
		return stats, err
	}
	oldValueIDs := make(map[uint32]struct{}, len(segments))
	for _, seg := range segments {
		oldValueIDs[seg.fileID] = struct{}{}
	}

	d, err := openReadOnlyNoLockWithRegistryV6(opts, valueLogIdentityPins, lock)
	if err != nil {
		return stats, err
	}

	// Reuse the successful Open's original generation/receipt before any
	// rewrite setup. Every return joins checked source disposal, and a hard
	// refusal retains that exact source/Manager/LOCK without a new keeper.
	source := d.idx.Load()
	source.retainOfflineSourceV1(d, lock)
	defer func() {
		metadata, charge, completionErr := source.finishOfflineSourceV1(retErr)
		source, d = nil, nil
		retErr = completionErr
		if metadata != nil && charge != 0 {
			metadata.RemovePending(charge)
		}
	}()

	capsuleRewrite := d.idx.Load() != nil && d.idx.Load().primary != nil && d.idx.Load().primary.CapsuleFormatV6()
	var offlineScope *indexGen
	var offlineParent *os.File
	if capsuleRewrite {
		offlineScope, err = d.captureOfflinePrimaryScopeV6()
		if err != nil {
			return stats, err
		}
		offlineParent = offlineScope.stableNamespaceParent
		defer func() {
			metadata, charge, cleanupErr := offlineScope.releaseOfflineNamespaceScopeV6()
			offlineScope, offlineParent = nil, nil
			retErr = errors.Join(retErr, cleanupErr)
			if metadata != nil && charge != 0 {
				metadata.RemovePending(charge)
			}
		}()
	}

	state := d.State()
	if state == nil {
		return stats, fmt.Errorf("vlog-rewrite: missing db state")
	}
	acquiredValueLogManager := d.valueLogManager
	acquiredValueLogSet := state.ValueLogSet
	if acquiredValueLogSet != nil {
		d.valueLogManager.Acquire(acquiredValueLogSet)
		defer func() {
			if acquiredValueLogSet != nil {
				original := acquiredValueLogSet
				acquiredValueLogSet = nil
				cleanupErr := acquiredValueLogManager.Release(original)
				d.retainOriginalCleanupError(cleanupErr)
				retErr = errors.Join(retErr, cleanupErr)
			}
		}()
	}
	if state.ValueLogSet == nil || len(state.ValueLogSet.Files) == 0 {
		return stats, fmt.Errorf("vlog-rewrite: no value-log segments found")
	}

	beforeSegs, beforeBytes, err := valueLogSegmentStats(opts.Dir)
	if err != nil {
		return stats, err
	}
	stats.SegmentsBefore = beforeSegs
	stats.BytesBefore = beforeBytes

	reader := newValueReader(state.ValueLogSet)
	collectionRootDescriptors, err := vacuumCollectCollectionRootDescriptors(d.Pager(), reader, state.SystemRootPageID)
	if err != nil {
		return stats, fmt.Errorf("vlog-rewrite: collect collection root descriptors: %w", err)
	}
	collectionRootLeafLogUsage, _, err := valueLogRewriteCollectionRootLeafLogUsageFromDescriptors(d.Pager(), collectionRootDescriptors)
	if err != nil {
		return stats, err
	}
	rewriteUsesLeafLog := opts.IndexOuterLeavesInValueLog

	reserved := rewriteReservedLanes(d.valueLogManager, rewriteUsesLeafLog)
	lane, startSeq := chooseRewriteLane(segments, reserved...)
	nextRID, err := rewriteRIDStartScanner(segments)
	if err != nil {
		return stats, err
	}
	maxBytes := opts.WALMaxSegmentBytes
	if maxBytes <= 0 {
		maxBytes = defaultValueLogRewriteSegmentBytes
	}
	if opts.IndexPackedValuePtr || rewriteUsesLeafLog {
		// Packed on-disk pointers store Offset as u32. Ensure rewritten segments
		// rotate so newly written pointers remain representable. Leaf-log refs
		// can store wider offsets, but the packed value-pointer path still needs
		// this cap for now.
		const packedMax = int64(^uint32(0)) - 4
		if maxBytes > packedMax {
			maxBytes = packedMax
		}
	}
	layout := resolveStorageLayout(opts.Dir)
	if d.valueLogSeqRecycler == nil {
		d.initValueLogSeqRecycler(layout)
	}
	writer := newRewriteWriter(layout.valueVLogDir, lane, startSeq, maxBytes, d.valueLogIdentityPins)
	writer.laneOverflow = newRewriteLaneOverflowFunc(opts.Dir, d.valueLogManager, rewriteUsesLeafLog)
	writer.laneRecycle = d.recycleRewriteLaneSeq
	writer.seqRecycler = d.valueLogSeqRecycler
	writer.onRecycledLeaf = d.noteRecycledLeafRawFileID
	writer.onAbortedLeaf = d.forgetRecycledLeafRawFileID
	writer.cipher = d.frameCipher
	writerCleanupAttempted := false
	defer func() {
		if !writerCleanupAttempted {
			writerCleanupAttempted = true
			cleanupErr := writer.Close()
			d.retainOriginalCleanupError(cleanupErr)
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()
	if rewriteUsesLeafLog {
		writer.ConfigureLeafLog(layout.leafVLogDir, rewriteLeafLogLaneID, maxRewriteLaneSeq(segments, rewriteLeafLogLaneID))
	}
	writer.nextRID = nextRID
	// Offline rewrite prioritizes final bytes on disk over encode CPU, so keep
	// compressed output whenever it reduces stored bytes.
	writer.SetKeepPolicy(0, 0, 0)
	writer.SetTemplateCompression(opts.ValueLog.TemplateMode, opts.ValueLog.TemplateConfig, opts.ValueLog.TemplateStore)
	compressionMode := opts.ValueLog.Compression
	if compressionMode == 0 {
		compressionMode = ValueLogCompressionAuto
	}
	blockCodec := opts.ValueLog.BlockCodec
	autoPolicy := opts.ValueLog.AutoPolicy
	if modeInh, codecInh, policyInh := valueLogIntentInheritance(opts); modeInh || codecInh || policyInh {
		if modeInh {
			compressionMode = ValueLogCompressionAuto
		}
		if codecInh {
			blockCodec = ValueLogBlockAuto
		}
		if policyInh {
			autoPolicy = ValueLogAutoBalanced
		}
	}
	offlineIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierColdCompact,
		opts.ValueLog.CompressionGoal,
		opts.Durability,
		compressionMode,
		autoPolicy,
		blockCodec,
		opts.ValueLog.AllowOuterLeafZSTD,
		opts.ValueLog.Generational.Policy == ValueLogGenerationOff,
	)
	offlineIntent.BalanceProfile = compresspolicy.BalanceProfile(opts.ValueLog.BalanceProfile)
	applyCompressionPolicyConfig(&offlineIntent, opts.ValueLog.PolicyConfig)
	offlineDec := compresspolicy.Resolve(offlineIntent, compresspolicy.StreamObservation{})
	writer.blockCompression = offlineDec.Enabled
	writer.setLeafBlockCompression(offlineDec.Enabled)
	offlineBaseIntent := offlineIntent
	offlineBaseIntent.Override.AllowOuterLeafZSTD = false
	offlineBaseDec := compresspolicy.Resolve(offlineBaseIntent, compresspolicy.StreamObservation{})
	offlineBaseBlockCodec := offlineBaseDec.Codec
	if !offlineBaseDec.Enabled || offlineBaseBlockCodec == valuelog.BlockCodecNone {
		offlineBaseBlockCodec = valuelogBlockCodecFromDB(blockCodec)
	}
	writer.blockCodec = offlineBaseBlockCodec
	if !rewriteUsesLeafLog && opts.ValueLog.CompressionGoal == CompressionGoalAuto && opts.ValueLog.BalanceProfile == CompressionBalanceAuto {
		writer.leafBlockCodec = valuelogBlockCodecFromDB(blockCodec)
	} else {
		offlineLeafResolveIntent := offlineIntent
		offlineLeafResolveIntent.Stream = compresspolicy.StreamLeafVLog
		offlineLeafDec := compresspolicy.Resolve(offlineLeafResolveIntent, compresspolicy.StreamObservation{})
		if !offlineLeafDec.Enabled || offlineLeafDec.Codec == valuelog.BlockCodecNone {
			writer.leafBlockCodec = valuelogBlockCodecFromDB(blockCodec)
		} else {
			writer.leafBlockCodec = offlineLeafDec.Codec
		}
	}
	writer.blockZSTDLevel = zstdEncoderLevelFromPolicy(offlineDec.ZSTDLevel)
	writer.leafBlockZSTDLevel = zstdEncoderLevelFromPolicy(offlineDec.ZSTDLevel)
	var offlineLeafIncompressible bool
	if rewriteUsesLeafLog && state.ValueLogSet != nil && len(state.ValueLogSet.Files) > 0 {
		var leafIDs []uint32
		for id, f := range state.ValueLogSet.Files {
			if f == nil || f.IsRemote() {
				continue
			}
			laneID, _ := valuelog.DecodeFileID(id)
			if laneID == rewriteLeafLogLaneID {
				leafIDs = append(leafIDs, id)
			}
		}
		sort.Slice(leafIDs, func(i, j int) bool { return leafIDs[i] < leafIDs[j] })
		if len(leafIDs) > 0 {
			offlineLeafIntent := offlineIntent
			offlineLeafIntent.Stream = compresspolicy.StreamLeafVLog
			if leafPromo, probed, promoErr := evaluateValueLogFilesPromotion(context.Background(), state.ValueLogSet.Files, leafIDs, offlineLeafIntent); promoErr == nil && probed {
				applyPromotionDecisionToRewriteWriter(writer, offlineDec, leafPromo, probed, true)
				offlineLeafIncompressible = leafPromo.Incompressible
			}
		}
	}
	writer.blockBatchMaxKLimit = offlineDec.MaxFrameK
	writer.blockBatchMaxRawCap = offlineDec.TargetFrameBytes
	if maxGroupedFrameRawBytes > 0 && (writer.blockBatchMaxRawCap == 0 || maxGroupedFrameRawBytes < writer.blockBatchMaxRawCap) {
		writer.blockBatchMaxRawCap = maxGroupedFrameRawBytes
	}
	if err := writer.ensureWriter(); err != nil {
		return stats, err
	}

	indexPath := filepath.Join(opts.Dir, indexFileName)
	newPath := filepath.Join(opts.Dir, indexNewFileName)
	bakPath := filepath.Join(opts.Dir, indexBakFileName)
	readyPath := filepath.Join(opts.Dir, indexReadyFileName)

	var pair *indexGen
	var newPager *pager.Pager
	if capsuleRewrite {
		pair, err = d.newOfflinePrimaryPairV6(offlineScope, opts.ChunkSize)
		if err != nil {
			return stats, err
		}
		newPager = pair.pager
	} else {
		if err := removePersistentFileBestEffort(opts.Dir, newPath, durabilitycut.ResourceIndex); err != nil {
			return stats, err
		}
		if err := removePersistentFileBestEffort(opts.Dir, readyPath, durabilitycut.ResourceIndex); err != nil {
			return stats, err
		}

		_, newStatErr := os.Stat(newPath)
		newCreated := os.IsNotExist(newStatErr)
		newPager, err = pager.Open(newPath, opts.ChunkSize)
		if err != nil {
			return stats, err
		}
		if err := observeCreatedPersistentFile(opts.Dir, newPath, durabilitycut.ResourceIndex, newCreated); err != nil {
			_ = newPager.Close()
			return stats, err
		}
		if _, err := newPager.Alloc(2); err != nil {
			_ = newPager.Close()
			return stats, err
		}

	}

	closeReplacement := func() error {
		if pair != nil {
			return pair.close()
		}
		return newPager.Close()
	}
	offlineFinishOwnsCleanup := false
	if pair != nil {
		staging, identityErr := primaryJointDecisionForV6(offlineParent, pair, durableRootSelectionV1{})
		if identityErr != nil {
			return stats, errors.Join(identityErr, pair.close())
		}
		defer func() {
			closeErr := pair.close()
			retErr = errors.Join(retErr, closeErr)
			if !offlineFinishOwnsCleanup && closeErr == nil {
				retErr = errors.Join(retErr, cleanupOfflinePrimaryStageV6(opts.Dir, offlineParent, indexNewFileName, staging.Data), cleanupOfflinePrimaryStageV6(opts.Dir, offlineParent, primaryNewFileName, staging.Primary))
			}
		}()
	}

	alloc := &pagerAllocator{p: newPager}
	ptrMap := make(map[recordKey]recordLoc)
	allowOfflineValueDict := allowValueRewriteDictForIntent(offlineIntent)
	preferredDictGlobal := uint64(0)
	if allowOfflineValueDict {
		var dictScanErr error
		preferredDictGlobal, dictScanErr = scanValueLogSetPreferredDictID(state.ValueLogSet)
		if dictScanErr != nil {
			_ = closeReplacement()
			return stats, dictScanErr
		}
	}
	if rewriteUsesLeafLog && allowRewriteDictForIntent(offlineIntent) && !offlineLeafIncompressible {
		leafDictID, leafDictBytes, leafDictUseRawPages, err := prepareRewriteLeafDictWithAtomicPublishForIntent(d.Pager(), state, offlineIntent, opts.ValueLog.DictCurrentForClass, opts.ValueLog.DictLeafPayloadMode, opts.ValueLog.DictLookup, opts.ValueLog.DictPut, opts.ValueLog.DictSetCurrentForClass, opts.ValueLog.DictSetLeafPayloadMode, nil, opts.ValueLog.DictTrain)
		if err != nil {
			_ = closeReplacement()
			return stats, err
		}
		if leafDictID != 0 && len(leafDictBytes) > 0 {
			writer.SetLeafDictMode(leafDictID, leafDictBytes, leafDictUseRawPages)
		}
	}

	readValueBatch := d.valueLogManager.ReadUnsafeAppendBatch
	if d.valueLogManager.PreparedReadProfile().HasTemplateLookup {
		// Template expansion can exceed the source frame's raw size. Keep
		// decoding one value at a time when that expansion is possible.
		readValueBatch = nil
	} else {
		// Each offline iterator maps all subrecords of a rewritten frame
		// together. Avoid retaining decoded frames and per-segment cache
		// metadata in this private source.
		d.valueLogManager.SetGroupedFrameCacheEntries(0)
	}
	buildTreeFromIterator := func(iter iteratorWithEntry, useLeafLog bool, rawOnly bool) (uint64, error) {
		if rawOnly && writer != nil && (writer.leafDictID != 0 || len(writer.leafDict) > 0) {
			savedID, savedDict := writer.leafDictID, writer.leafDict
			writer.leafDictID, writer.leafDict = 0, nil
			defer func() {
				writer.leafDictID, writer.leafDict = savedID, savedDict
			}()
		}
		rewriter := &rewriteIterator{
			inner:               iter,
			ptrMap:              ptrMap,
			vlogs:               state.ValueLogSet,
			writer:              writer,
			readValue:           d.valueLogManager.Read,
			readValueBatch:      readValueBatch,
			dictLookup:          opts.ValueLog.DictLookup,
			preferredDictGlobal: preferredDictGlobal,
			rawOnly:             rawOnly,
			disableDict:         !allowOfflineValueDict,
			enforceTargetCodec:  opts.ValueLog.CompressionGoal != CompressionGoalAuto || opts.ValueLog.BalanceProfile != CompressionBalanceAuto || (offlineIntent.Override.HasMode && offlineIntent.Override.Mode == compresspolicy.ModeBlock && offlineIntent.Override.HasBlockCodec),
			enforceFrameRawCap:  maxGroupedFrameRawBytes > 0,
			intent:              offlineIntent,
			baseDecision:        offlineDec,
			baseBlockCodec:      offlineBaseBlockCodec,
		}
		if !rewriter.Valid() {
			if err := rewriter.Error(); err != nil {
				closeErr := rewriter.Close()
				if capsuleRewrite {
					err = errors.Join(err, closeErr)
				}
				return 0, err
			}
		}
		buildOpts := bulk.BuildOptions{
			LeafPrefixCompression:     opts.LeafPrefixCompression,
			LeafColumnar:              opts.IndexColumnarLeaves,
			PackedValuePtr:            opts.IndexPackedValuePtr,
			InternalBaseDelta:         opts.IndexInternalBaseDelta && !useLeafLog,
			InternalPrefixCompression: opts.IndexInternalPrefixCompression,
			InternalCompactChildRefs:  opts.IndexInternalCompactChildRefs,
			ShortestSeparators:        opts.IndexShortestSeparators,
		}
		if useLeafLog {
			buildOpts.LeafPageLog = writer
		}
		newRoot, err := bulk.BuildWithOptions(rewriter, alloc, newPager, buildOpts)
		closeErr := rewriter.Close()
		if capsuleRewrite {
			err = errors.Join(err, closeErr)
		}
		if err != nil {
			return 0, err
		}
		// Pointer mappings returned while grouped dict batches are still pending
		// rely on batch-flush offset stability; flush here so record-count stats
		// and subsequent tree builds observe committed batches.
		if err := writer.flushPendingBatches(); err != nil {
			return 0, err
		}
		stats.RecordsCopied = writer.records
		stats.TemplateRecordsAttempted = writer.templateAttempts
		stats.TemplateRecordsKept = writer.templateKept
		stats.TemplateInputBytes = writer.templateInBytes
		stats.TemplateOutputBytes = writer.templateOutBytes
		stats.TemplatePointerRecordsAttempted = writer.templatePointerAttempts
		stats.TemplatePointerRecordsKept = writer.templatePointerKept
		stats.TemplatePointerInputBytes = writer.templatePointerInBytes
		stats.TemplatePointerOutputBytes = writer.templatePointerOutBytes
		stats.TemplatePointerReasons = copyTemplateReasonMap(writer.templateClassReasonCounts(rewriteTemplateClassPointerValue))
		stats.TemplateOuterLeafRecordsAttempted = writer.templateOuterLeafAttempts
		stats.TemplateOuterLeafRecordsKept = writer.templateOuterLeafKept
		stats.TemplateOuterLeafInputBytes = writer.templateOuterLeafInBytes
		stats.TemplateOuterLeafOutputBytes = writer.templateOuterLeafOutBytes
		stats.TemplateOuterLeafReasons = copyTemplateReasonMap(writer.templateClassReasonCounts(rewriteTemplateClassOuterLeaf))
		return newRoot, nil
	}
	buildTree := func(root uint64, useLeafLog bool) (uint64, error) {
		iter := tree.New(d.Pager(), reader, root).
			IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		return buildTreeFromIterator(iter, useLeafLog, false)
	}
	buildCollectionTree := func(root uint64) (uint64, error) {
		useLeafLog := false
		if opts.IndexOuterLeavesInValueLog {
			var ok bool
			useLeafLog, ok = collectionRootLeafLogUsage[root]
			if !ok {
				var err error
				useLeafLog, err = valueLogRewriteCollectionRootUsesLeafLog(d.Pager(), root)
				if err != nil {
					return 0, err
				}
			}
		}
		return buildTree(root, useLeafLog)
	}

	if source := d.idx.Load(); source != nil && source.primary != nil && source.primary.CapsuleFormatV6() {
		roots, captureErr := d.CaptureRecoverableRootSetForInspection(context.Background())
		if captureErr != nil {
			_ = closeReplacement()
			return stats, captureErr
		}
		defer func() { retErr = errors.Join(retErr, d.retainResourceCleanupError(roots.ReleaseWithError())) }()

		produce := func(root RecoverableRoot) (rebuilt rebuiltDurableRootV1, err error) {
			snapshot := roots.AcquireSnapshotForRoot(root)
			if snapshot == nil {
				return rebuiltDurableRootV1{}, ErrRecoverableRootSetStale
			}
			defer func() {
				if closeErr := snapshot.Close(); closeErr != nil {
					original := rebuilt.resources
					rebuilt = rebuiltDurableRootV1{}
					err = errors.Join(err, closeErr, d.releaseCapturedRootResources(original))
					d.retainOriginalCleanupError(closeErr)
				}
			}()
			descriptors, e := vacuumCollectCollectionRootDescriptors(snapshot.idx.pager, &snapshot.reader, root.SystemRootPageID)
			if e != nil {
				return rebuiltDurableRootV1{}, e
			}
			replacements, e := valueLogRewriteCollectionRootsFromDescriptors(descriptors, buildCollectionTree)
			if e != nil {
				return rebuiltDurableRootV1{}, e
			}
			userRoot, e := buildTreeFromIterator(snapshot.tree.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection}), rewriteUsesLeafLog, false)
			if e != nil {
				return rebuiltDurableRootV1{}, e
			}
			var system iteratorWithEntry = tree.New(snapshot.idx.pager, &snapshot.reader, root.SystemRootPageID).IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
			if len(replacements) != 0 {
				system = &vacuumSystemRootRewriteIterator{base: system, replacements: replacements}
			}
			systemRoot, e := buildTreeFromIterator(system, d.systemRootUsesOuterLeaves(), true)
			if e != nil {
				return rebuiltDurableRootV1{}, e
			}
			meta := page.MetaPageBody{CommitSeq: root.CommitSeq, UserRootPageID: userRoot, SystemRootPageID: systemRoot, TotalPages: newPager.PageCount(), AppliedCommandLSN: root.AppliedCommandLSN, MaxEntryRevision: root.MaxEntryRevision}
			if e = writer.Sync(); e != nil {
				return rebuiltDurableRootV1{}, e
			}
			registered, e := captureOfflineRewriteDurableResourcesV1(d, writer)
			if e != nil {
				return rebuiltDurableRootV1{}, e
			}
			if e = d.releaseCapturedRootResources(registered); e != nil {
				return rebuiltDurableRootV1{}, e
			}
			sourceResources, _, _, _ := roots.resourcesForRootExact(root)
			resources, e := d.captureRebuiltIndexDurableResourcesFromV1(newPager, meta, sourceResources)
			return rebuiltDurableRootV1{meta: meta, resources: resources, storeID: d.storeID}, e
		}
		offlineFinishOwnsCleanup = true
		err = d.finishOfflinePrimaryPairV6(offlineParent, pair, roots, produce, true, func() error {
			writerCleanupAttempted = true
			closeErr := writer.Close()
			d.retainOriginalCleanupError(closeErr)
			if acquiredValueLogSet != nil {
				original := acquiredValueLogSet
				acquiredValueLogSet = nil
				cleanupErr := acquiredValueLogManager.Release(original)
				d.retainOriginalCleanupError(cleanupErr)
				closeErr = errors.Join(closeErr, cleanupErr)
			}
			return closeErr
		})
		if err != nil {
			return stats, err
		}
		// All selected/alternate/proof pointers now name the committed pair's
		// new segments. Only this completed decision authorizes old deletion.
		if err = removeOldValueLogSegments(segments); err != nil {
			return stats, err
		}
		if err = updateValueLogHealthAfterRewrite(opts.Dir, oldValueIDs, nil); err != nil && opts.NotifyError != nil {
			opts.NotifyError(fmt.Errorf("value-log health update after rewrite: %w", err))
		}
		stats.SegmentsAfter, stats.BytesAfter, err = valueLogSegmentStats(opts.Dir)
		return stats, err
	}

	collectionRootReplacements, err := valueLogRewriteCollectionRootsFromDescriptors(collectionRootDescriptors, buildCollectionTree)
	if err != nil {
		_ = closeReplacement()
		return stats, err
	}

	userRoot, err := buildTree(state.RootPageID, opts.IndexOuterLeavesInValueLog)
	if err != nil {
		_ = closeReplacement()
		return stats, err
	}

	var sysIter iteratorWithEntry = tree.New(d.Pager(), reader, state.SystemRootPageID).
		IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
	if len(collectionRootReplacements) > 0 {
		sysIter = &vacuumSystemRootRewriteIterator{
			base:         sysIter,
			replacements: collectionRootReplacements,
		}
	}
	sysRoot, err := buildTreeFromIterator(sysIter, d.systemRootUsesOuterLeaves(), true)
	if err != nil {
		_ = closeReplacement()
		return stats, err
	}

	meta := d.meta
	meta.CommitSeq++
	meta.UserRootPageID = userRoot
	meta.SystemRootPageID = sysRoot
	meta.FreelistHeadID = 0
	meta.TotalPages = newPager.PageCount()

	if err := writer.Sync(); err != nil {
		_ = closeReplacement()
		return stats, err
	}
	durableResources, err := captureOfflineRewriteDurableResourcesV1(d, writer)
	if err != nil {
		_ = closeReplacement()
		return stats, err
	}
	defer func() {
		if durableResources != nil {
			original := durableResources
			durableResources = nil
			retErr = errors.Join(retErr, d.releaseCapturedRootResources(original))
		}
	}()
	if err := writeRebuiltDurableRootV1WithFreeAndStoreID(opts.Dir, newPath, newPager, meta, durableResources, nil, d.storeID); err != nil {
		_ = closeReplacement()
		return stats, err
	}
	if err := writePersistentFile(opts.Dir, readyPath, []byte("ready\n"), 0o644, durabilitycut.ResourceIndex); err != nil {
		_ = closeReplacement()
		return stats, err
	}
	if runtime.GOOS != "windows" {
		if err := syncNewFileNamespaceDirectory(opts.Dir, durabilitycut.ResourceIndex); err != nil {
			_ = closeReplacement()
			return stats, err
		}
	}
	if err := newPager.Close(); err != nil {
		return stats, err
	}
	// Finish the original temporary durable-resource edge before source Close
	// or canonical replacement; a failed last action cannot become late debt
	// hidden behind a previously successful DB.Close.
	originalResources := durableResources
	durableResources = nil
	cleanupErr := d.releaseCapturedRootResources(originalResources)
	originalResources = nil
	writerCleanupAttempted = true
	writerErr := writer.Close()
	d.retainOriginalCleanupError(writerErr)
	cleanupErr = errors.Join(cleanupErr, writerErr)
	if acquiredValueLogSet != nil {
		original := acquiredValueLogSet
		acquiredValueLogSet = nil
		setErr := acquiredValueLogManager.Release(original)
		d.retainOriginalCleanupError(setErr)
		cleanupErr = errors.Join(cleanupErr, setErr)
	}
	if cleanupErr != nil {
		return stats, cleanupErr
	}
	if err := d.Close(); err != nil {
		return stats, err
	}

	if err := removePersistentFileBestEffort(opts.Dir, bakPath, durabilitycut.ResourceIndex); err != nil {
		return stats, err
	}
	if _, err := renamePersistentFile(opts.Dir, indexPath, bakPath, durabilitycut.ResourceIndex); err != nil {
		return stats, err
	}
	if renamed, err := renamePersistentFile(opts.Dir, newPath, indexPath, durabilitycut.ResourceIndex); err != nil {
		if !renamed {
			_, rollbackErr := renamePersistentFile(opts.Dir, bakPath, indexPath, durabilitycut.ResourceIndex)
			return stats, errors.Join(err, rollbackErr)
		}
		return stats, err
	}
	if err := removePersistentFileBestEffort(opts.Dir, readyPath, durabilitycut.ResourceIndex); err != nil {
		return stats, err
	}
	if err := removePersistentFileBestEffort(opts.Dir, bakPath, durabilitycut.ResourceIndex); err != nil {
		return stats, err
	}
	if runtime.GOOS != "windows" {
		if err := syncNewFileNamespaceDirectory(opts.Dir, durabilitycut.ResourceIndex); err != nil {
			return stats, err
		}
	}

	if err := removeOldValueLogSegments(segments); err != nil {
		return stats, err
	}
	if err := updateValueLogHealthAfterRewrite(opts.Dir, oldValueIDs, nil); err != nil {
		if opts.NotifyError != nil {
			opts.NotifyError(fmt.Errorf("value-log health update after rewrite: %w", err))
		}
	}

	afterSegs, afterBytes, err := valueLogSegmentStats(opts.Dir)
	if err != nil {
		return stats, err
	}
	stats.SegmentsAfter = afterSegs
	stats.BytesAfter = afterBytes

	return stats, nil
}

func valueLogRewriteCollectionRootsFromDescriptors(descriptors []vacuumCollectionRootDescriptor, buildTree func(uint64) (uint64, error)) ([]vacuumCollectionRootReplacement, error) {
	if buildTree == nil {
		return nil, errors.New("vlog-rewrite: missing collection root builder")
	}
	return vacuumRewriteCollectionRootDescriptors(descriptors, func(descriptor vacuumCollectionRootDescriptor) (uint64, error) {
		return buildTree(descriptor.rootID)
	}, "vlog-rewrite: rewrite collection root")
}

func valueLogRewriteCollectionRootLeafLogUsageFromDescriptors(oldPager *pager.Pager, descriptors []vacuumCollectionRootDescriptor) (map[uint64]bool, bool, error) {
	usage := make(map[uint64]bool, len(descriptors))
	anyLeafLog := false
	for _, descriptor := range descriptors {
		if _, ok := usage[descriptor.rootID]; ok {
			continue
		}
		useLeafLog, err := valueLogRewriteCollectionRootUsesLeafLog(oldPager, descriptor.rootID)
		if err != nil {
			return nil, false, fmt.Errorf("vlog-rewrite: inspect collection root %q storage: %w", string(descriptor.key), err)
		}
		usage[descriptor.rootID] = useLeafLog
		if useLeafLog {
			anyLeafLog = true
		}
	}
	return usage, anyLeafLog, nil
}

func valueLogRewriteCollectionRootUsesLeafLog(oldPager *pager.Pager, rootID uint64) (bool, error) {
	if rootID == 0 {
		return false, nil
	}
	return treeUsesAllOuterLeafRefs(oldPager, rootID)
}

func treeInspectOuterLeafRefsWalk(p *pager.Pager, id uint64) (allOuter bool, anyOuter bool, hasPrimaryDir bool, err error) {
	data, err := p.Get(id)
	if err != nil {
		return false, false, false, err
	}
	n := node.NewNodeView(data)
	switch n.Type() {
	case page.PageTypeInternal:
		if n.Count() == 0 {
			return true, false, false, nil
		}
		if n.InternalLeafLogRefsEnabled() {
			if err := n.ValidateInternalLeafLogRefs(); err != nil {
				return false, false, false, err
			}
			return true, true, false, nil
		}
		it, err := n.NewInternalChildIter()
		if err != nil {
			return false, false, false, err
		}
		allOuter = true
		for {
			childID, ok, err := it.Next()
			if err != nil {
				return false, false, false, err
			}
			if !ok {
				return allOuter, anyOuter, hasPrimaryDir, nil
			}
			childAll, childAny, childPrimary, err := treeInspectOuterLeafRefsWalk(p, childID)
			if err != nil {
				return false, false, false, err
			}
			if !childAll {
				allOuter = false
			}
			if childAny {
				anyOuter = true
			}
			if childPrimary {
				hasPrimaryDir = true
			}
			// Short-circuit once we know the tree is either mixed (both outer
			// and pager leaves) or contains a primary directory: neither
			// all-outer nor zero-outer can hold.
			if hasPrimaryDir || (!allOuter && anyOuter) {
				return false, anyOuter, hasPrimaryDir, nil
			}
		}
	case page.PageTypePrimaryDirectory:
		if _, err := node.DecodePrimaryDirectory(data); err != nil {
			return false, false, false, err
		}
		return false, false, true, nil
	case page.PageTypeLeaf:
		return false, false, false, nil
	default:
		return false, false, false, fmt.Errorf("vlog-rewrite: unexpected page type %d at page %d", n.Type(), id)
	}
}

func valueLogRewriteInspectCollectionRootStorageNoHook(oldPager *pager.Pager, rootID uint64) (OrderedRootStoragePolicy, bool, error) {
	if rootID == 0 {
		return OrderedRootStoragePagerLeaves, true, nil
	}
	if oldPager == nil {
		return OrderedRootStorageDefault, false, errors.New("vacuum: missing pager")
	}
	allOuter, anyOuter, hasPrimaryDir, err := treeInspectOuterLeafRefsWalk(oldPager, rootID)
	if err != nil {
		return OrderedRootStorageDefault, false, err
	}
	if allOuter && anyOuter && !hasPrimaryDir {
		return OrderedRootStorageValueLogLeaves, false, nil
	}
	// Only affirmatively certify zero outer leaf refs when no ChildRefLeafLog
	// internal page and no PrimaryDirectory exists anywhere in the tree. Mixed
	// pager+outer-leaf trees return zeroOuterLeafRefs=false so ledger tracking
	// fails closed instead of stamping an unsound no-op leaf-ptr delta.
	return OrderedRootStoragePagerLeaves, !anyOuter && !hasPrimaryDir, nil
}

func valueLogRewriteInspectCollectionRootStorage(oldPager *pager.Pager, rootID uint64) (OrderedRootStoragePolicy, bool, error) {
	runValueLogRewriteInspectRootStorageHook(rootID)
	return valueLogRewriteInspectCollectionRootStorageNoHook(oldPager, rootID)
}

func valueLogRewriteCollectionRootStoragePolicy(oldPager *pager.Pager, rootID uint64) (OrderedRootStoragePolicy, error) {
	policy, _, err := valueLogRewriteInspectCollectionRootStorage(oldPager, rootID)
	return policy, err
}

type rewriteCreatedSegment struct {
	path   string
	fileID uint32
	// identity is captured from the writer's exact active handle at creation or
	// rotation time. Packed promotion must match it after flush and relative
	// reopen; zero is retained only for legacy test fixtures.
	identity           rootpublication.StableIdentity
	exclusivelyCreated bool
	rotatedForMaxSize  bool
	minRecordEstimate  int64
}

type rewriteWriter struct {
	cipher           *crypto.FrameCipher
	walDir           string
	lane             uint32
	seq              uint32
	maxSize          int64
	leafDir          string
	leafLane         uint32
	leafSeq          uint32
	leafSeqAllocator LeafPageLogSequenceReserver
	laneOverflow     func(exhausted map[uint32]struct{}) (lane uint32, startSeq uint32, ok bool, err error)
	laneRecycle      func(exhausted map[uint32]struct{}) (lane uint32, seq uint32, ok bool, err error)
	seqRecycler      *valuelog.SeqRecycler
	onRecycledLeaf   func(rawFileID uint32)
	onAbortedLeaf    func(rawFileID uint32)
	exhaustedLanes   map[uint32]struct{}
	nextRID          uint64
	ridAlloc         *rewriteRIDAllocator
	// currentPath/currentFileID cache the active writer segment identity so
	// CurrentValueLogSegment can avoid per-call path/fileID recomputation.
	currentPath            string
	currentFileID          uint32
	currentIdentity        rootpublication.StableIdentity
	leafCurrentPath        string
	leafCurrentFileID      uint32
	stableResourcePins     *rootpublication.IdentityPinRegistry
	stableResourceMetadata *retainedalloc.Owner
	stableRegistryErr      error
	leafStaging            bool
	leafStagingRoot        string
	leafDirectDest         bool
	leafDirectDestCreate   func(path string, fileID uint32) (*os.File, rootpublication.StableIdentity, error)
	lastLeafRecordLen      uint32
	lastLeafAppendFrames   int
	lastLeafAppendMaxK     int
	emittedLeafCodecMask   uint16
	// blockCompression enables per-frame block compression for dictID=0 append
	// paths (used by online rewrite). Offline rewrites use AppendRawRecord and do
	// not consult this setting.
	blockCompression           bool
	leafBlockCompression       bool
	leafBlockCompressionSet    bool
	blockCodec                 valuelog.BlockCodec
	leafBlockCodec             valuelog.BlockCodec
	blockZSTDLevel             zstd.EncoderLevel
	leafBlockZSTDLevel         zstd.EncoderLevel
	valueDictDisableFastDecode bool
	leafDictDisableFastDecode  bool
	blockBatchMaxKLimit        int
	segmentValueBatchMaxKLimit int
	blockBatchMaxRawCap        int
	coldValueFrameCap          int
	keepIoNsPerByte            float64
	keepEncodeNsRaw            float64
	keepSafetyMargin           float64
	leafDictID                 uint64
	leafDict                   []byte
	hideUnpublishedManager     *valuelog.Manager
	hiddenUnpublishedIDs       []uint32
	leafDictUseRawPages        bool
	valueDictID                uint64
	valueDict                  []byte
	templateMode               template.Mode
	templateEngineValue        *template.Engine
	templateEngineOuterLeaf    *template.Engine
	templateStore              template.Store
	templateCfg                template.Config
	templateAttempts           int
	templateKept               int
	templateInBytes            int64
	templateOutBytes           int64

	templatePointerAttempts int
	templatePointerKept     int
	templatePointerInBytes  int64
	templatePointerOutBytes int64

	templateOuterLeafAttempts int
	templateOuterLeafKept     int
	templateOuterLeafInBytes  int64
	templateOuterLeafOutBytes int64
	w                         *valuelog.Writer
	leafW                     *valuelog.Writer
	records                   int
	createdIDs                []uint32
	createdSegments           []rewriteCreatedSegment
	createdSegmentsPublishIdx int

	pendingBlockStart   int64
	pendingBlockRaw     int
	pendingBlockArena   []byte
	pendingBlockRecords []valuelog.Record
	pendingBlockPtrs    []page.ValuePtr
	pendingBlockDst     []page.ValuePtr

	pendingDictID      uint64
	pendingDict        []byte
	pendingDictStart   int64
	pendingDictRaw     int
	pendingDictArena   []byte
	pendingDictRecords []valuelog.Record
	pendingDictPtrs    []page.ValuePtr
	pendingDictDst     []page.ValuePtr

	leafCompactScratch []byte
	leafCompactArena   []byte
	leafBatchRecords   []valuelog.Record
	leafBatchValuePtrs []page.ValuePtr
}

type rewriteTemplateClass uint8

const (
	rewriteTemplateClassPointerValue rewriteTemplateClass = iota
	rewriteTemplateClassOuterLeaf
)

func newRewriteWriter(walDir string, lane, startSeq uint32, maxSize int64, originalRegistry ...*rootpublication.IdentityPinRegistry) *rewriteWriter {
	var registry *rootpublication.IdentityPinRegistry
	if len(originalRegistry) != 0 {
		registry = originalRegistry[0]
	}
	return &rewriteWriter{walDir: walDir, lane: lane, seq: startSeq, maxSize: maxSize, stableResourcePins: registry}
}

const rewriteLeafLogLaneID uint32 = valuelog.ReservedLeafLogLaneID

func (w *rewriteWriter) ConfigureLeafLog(leafDir string, lane, startSeq uint32) {
	if w == nil {
		return
	}
	w.leafDir = leafDir
	w.leafLane = lane
	w.leafSeq = startSeq
}

func (w *rewriteWriter) ensureLeafMinSeq(minSeq uint32) {
	if w == nil || minSeq == 0 {
		return
	}
	if minSeq > w.leafSeq {
		w.leafSeq = minSeq
	}
}

func (w *rewriteWriter) bindStableResourcePinRegistry(registry *rootpublication.IdentityPinRegistry) error {
	if w == nil || registry == nil {
		return fmt.Errorf("%w: standalone leaf writer requires the DB-scoped pin registry", rootpublication.ErrUnresolvedResource)
	}
	if w.stableResourcePins == registry && w.stableRegistryErr == nil {
		return nil
	}
	if w.leafW != nil || w.stableResourcePins != nil {
		w.stableRegistryErr = fmt.Errorf("%w: stable leaf registry installed after writer open or differs from its original registry", rootpublication.ErrUnresolvedResource)
		return w.stableRegistryErr
	}
	w.stableResourcePins = registry
	return nil
}

func (w *rewriteWriter) bindStableResourceMetadata(owner *retainedalloc.Owner) error {
	if w == nil {
		return rootpublication.ErrResourceOwnership
	}
	if w.leafW != nil && w.stableResourceMetadata != owner {
		return rootpublication.ErrResourceOwnership
	}
	w.stableResourceMetadata = owner
	return nil
}

func (w *rewriteWriter) configureLeafStaging(stagingRoot string) {
	if w != nil {
		w.leafStaging = true
		w.leafStagingRoot = filepath.Clean(stagingRoot)
		w.leafDirectDest = false
		w.leafDirectDestCreate = nil
	}
}

func (w *rewriteWriter) configureLeafDirectDestination() {
	if w != nil {
		w.leafStaging = false
		w.leafStagingRoot = ""
		w.leafDirectDest = true
	}
}

func (w *rewriteWriter) setLeafDirectDestinationCreator(fn func(path string, fileID uint32) (*os.File, rootpublication.StableIdentity, error)) {
	if w != nil {
		w.leafDirectDestCreate = fn
	}
}

func (w *rewriteWriter) setLeafPageLogSeqAllocator(seqAlloc LeafPageLogSequenceReserver) {
	if w == nil {
		return
	}
	w.leafSeqAllocator = seqAlloc
}

func (w *rewriteWriter) leafPageLogSeqFloor() uint32 {
	if w == nil {
		return 0
	}
	return w.leafSeq
}

func (w *rewriteWriter) leafPageLogRIDAllocator() *rewriteRIDAllocator {
	if w == nil {
		return nil
	}
	if w.ridAlloc != nil {
		return w.ridAlloc
	}
	return newRewriteRIDAllocator(w.nextRID, nil)
}

func (w *rewriteWriter) setLeafPageLogRIDAllocator(ridAlloc *rewriteRIDAllocator) {
	if w == nil || ridAlloc == nil {
		return
	}
	w.ridAlloc = ridAlloc
	w.nextRID = 0
}

func (w *rewriteWriter) cloneLeafPageLogLane(seqAlloc *leafLogSeqAllocator, ridAlloc *rewriteRIDAllocator) (LeafPageLog, error) {
	if w == nil {
		return nil, errors.New("vlog-rewrite: nil writer")
	}
	if w.leafDir == "" {
		return nil, errors.New("vlog-rewrite: leaf lane cloning requires a leaf writer")
	}
	clone := newRewriteWriter(w.walDir, w.lane, 0, w.maxSize)
	clone.cipher = w.cipher
	clone.leafDir = w.leafDir
	clone.leafLane = w.leafLane
	clone.leafStaging = w.leafStaging
	clone.leafStagingRoot = w.leafStagingRoot
	clone.leafDirectDest = w.leafDirectDest
	clone.leafDirectDestCreate = w.leafDirectDestCreate
	clone.leafSeqAllocator = seqAlloc
	clone.ridAlloc = ridAlloc
	clone.stableResourcePins = w.stableResourcePins
	clone.stableResourceMetadata = w.stableResourceMetadata
	clone.stableRegistryErr = w.stableRegistryErr
	clone.blockCompression = w.blockCompression
	clone.leafBlockCompression = w.leafBlockCompression
	clone.leafBlockCompressionSet = w.leafBlockCompressionSet
	clone.blockCodec = w.blockCodec
	clone.leafBlockCodec = w.leafBlockCodec
	clone.blockZSTDLevel = w.blockZSTDLevel
	clone.leafBlockZSTDLevel = w.leafBlockZSTDLevel
	clone.blockBatchMaxKLimit = w.blockBatchMaxKLimit
	clone.segmentValueBatchMaxKLimit = w.segmentValueBatchMaxKLimit
	clone.blockBatchMaxRawCap = w.blockBatchMaxRawCap
	clone.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
	clone.SetTemplateCompression(w.templateMode, w.templateCfg, w.templateStore)
	clone.SetLeafDictMode(w.leafDictID, w.leafDict, w.leafDictUseRawPages)
	return clone, nil
}

func (w *rewriteWriter) resetLeafLogSeqAtLeast(seq uint32) error {
	if w == nil || w.leafDir == "" || seq <= w.leafSeq {
		return nil
	}
	if w.leafW != nil {
		if err := w.leafW.Close(); err != nil {
			return err
		}
		w.leafW = nil
	}
	if w.leafSeqAllocator != nil {
		advancer, ok := w.leafSeqAllocator.(interface{ AdvanceAtLeast(uint32) })
		if !ok {
			return errors.New("vlog-rewrite: leaf log sequence authority cannot advance floor")
		}
		advancer.AdvanceAtLeast(seq)
	}
	w.leafSeq = seq
	w.leafCurrentPath = ""
	w.leafCurrentFileID = 0
	return nil
}

var rewriteWriterStableIdentity = func(w *valuelog.Writer) (rootpublication.StableIdentity, error) {
	return w.StableIdentity()
}

func (w *rewriteWriter) noteCreatedSegment(path string, fileID uint32, writer *valuelog.Writer) error {
	if w == nil || path == "" || fileID == 0 {
		return nil
	}
	if writer == nil {
		return errors.New("vlog-rewrite: created segment has no writer handle")
	}
	identity, err := rewriteWriterStableIdentity(writer)
	if err != nil {
		return err
	}
	w.createdIDs = append(w.createdIDs, fileID)
	w.createdSegments = append(w.createdSegments, rewriteCreatedSegment{
		path:               path,
		fileID:             fileID,
		identity:           identity,
		exclusivelyCreated: writer.ExclusivelyCreated(),
	})
	return nil
}

func rewriteDictFrameRecordLen(rawPayloadBytes, k int) int64 {
	if rawPayloadBytes < 0 {
		rawPayloadBytes = 0
	}
	if k < 1 {
		k = 1
	}
	bodyLen := valuelog.FrameHeaderSize + (k * 8) + ((k + 1) * 4) + rawPayloadBytes
	return int64(valuelog.HeaderSize + bodyLen)
}

func (w *rewriteWriter) hasPendingDictBatch() bool {
	return w != nil && len(w.pendingDictRecords) > 0
}

func (w *rewriteWriter) hasPendingBlockBatch() bool {
	return w != nil && len(w.pendingBlockRecords) > 0
}

func (w *rewriteWriter) resetPendingBlockBatch() {
	if w == nil {
		return
	}
	w.pendingBlockStart = 0
	w.pendingBlockRaw = 0
	if cap(w.pendingBlockArena) > rewriteBlockBatchMaxRawBytes*2 {
		w.pendingBlockArena = nil
	} else {
		w.pendingBlockArena = w.pendingBlockArena[:0]
	}
	w.pendingBlockRecords = w.pendingBlockRecords[:0]
	w.pendingBlockPtrs = w.pendingBlockPtrs[:0]
}

func (w *rewriteWriter) resetPendingDictBatch() {
	if w == nil {
		return
	}
	w.pendingDictID = 0
	w.pendingDict = nil
	w.pendingDictStart = 0
	w.pendingDictRaw = 0
	if cap(w.pendingDictArena) > rewriteBlockBatchMaxRawBytes*2 {
		w.pendingDictArena = nil
	} else {
		w.pendingDictArena = w.pendingDictArena[:0]
	}
	w.pendingDictRecords = w.pendingDictRecords[:0]
	w.pendingDictPtrs = w.pendingDictPtrs[:0]
}

func (w *rewriteWriter) flushPendingBlockBatch() error {
	if w == nil || !w.hasPendingBlockBatch() {
		return nil
	}
	if w.w == nil {
		return errors.New("vlog-rewrite: nil writer")
	}
	n := len(w.pendingBlockRecords)
	if cap(w.pendingBlockDst) < n {
		w.pendingBlockDst = make([]page.ValuePtr, n)
	}
	dst := w.pendingBlockDst[:n]
	ptrs, _, err := w.w.AppendFrameWithStatsInto(0, nil, w.pendingBlockRecords, dst)
	if err != nil {
		return err
	}
	if len(ptrs) != n {
		return fmt.Errorf("vlog-rewrite: block batch pointer count mismatch got=%d want=%d", len(ptrs), n)
	}
	if len(w.pendingBlockPtrs) == n {
		for i := range ptrs {
			if ptrs[i].FileID != w.pendingBlockPtrs[i].FileID ||
				ptrs[i].Offset != w.pendingBlockPtrs[i].Offset ||
				page.ValuePtrSubIndex(ptrs[i]) != page.ValuePtrSubIndex(w.pendingBlockPtrs[i]) {
				return fmt.Errorf(
					"vlog-rewrite: block batch pointer mismatch idx=%d got=(file=%d,off=%d,sub=%d) want=(file=%d,off=%d,sub=%d)",
					i,
					ptrs[i].FileID,
					ptrs[i].Offset,
					page.ValuePtrSubIndex(ptrs[i]),
					w.pendingBlockPtrs[i].FileID,
					w.pendingBlockPtrs[i].Offset,
					page.ValuePtrSubIndex(w.pendingBlockPtrs[i]),
				)
			}
		}
	}
	w.records += n
	w.resetPendingBlockBatch()
	return nil
}

func (w *rewriteWriter) noteCurrentSegmentRecordEstimate(estimate int64) {
	if w == nil || estimate <= 0 || len(w.createdSegments) == 0 {
		return
	}
	seg := &w.createdSegments[len(w.createdSegments)-1]
	if seg.minRecordEstimate == 0 || estimate < seg.minRecordEstimate {
		seg.minRecordEstimate = estimate
	}
}

func (w *rewriteWriter) maybeRotateForEstimate(estimate int64) error {
	if w == nil || w.w == nil {
		return nil
	}
	if w.maxSize <= 0 {
		return nil
	}
	if estimate < 0 {
		estimate = 0
	}
	if w.w.Size() == 0 {
		w.noteCurrentSegmentRecordEstimate(estimate)
		return nil
	}
	if w.w.Size()+estimate <= w.maxSize {
		w.noteCurrentSegmentRecordEstimate(estimate)
		return nil
	}
	prevIdx := len(w.createdSegments) - 1
	if err := w.rotate(); err != nil {
		return err
	}
	if prevIdx >= 0 && prevIdx < len(w.createdSegments) {
		w.createdSegments[prevIdx].rotatedForMaxSize = true
	}
	w.noteCurrentSegmentRecordEstimate(estimate)
	return nil
}

func (w *rewriteWriter) flushPendingDictBatch() error {
	if w == nil || !w.hasPendingDictBatch() {
		return nil
	}
	if w.w == nil {
		return errors.New("vlog-rewrite: nil writer")
	}
	n := len(w.pendingDictRecords)
	if cap(w.pendingDictDst) < n {
		w.pendingDictDst = make([]page.ValuePtr, n)
	}
	dst := w.pendingDictDst[:n]
	ptrs, _, err := w.w.AppendFrameWithStatsInto(w.pendingDictID, w.pendingDict, w.pendingDictRecords, dst)
	if err != nil {
		return err
	}
	if len(ptrs) != n {
		return fmt.Errorf("vlog-rewrite: dict batch pointer count mismatch got=%d want=%d", len(ptrs), n)
	}
	if len(w.pendingDictPtrs) == n {
		for i := range ptrs {
			// Returned pointers may carry a non-zero record-length hint while the
			// predicted pointers intentionally use hint=0 to avoid depending on
			// post-encode frame length. Offset+file must still match.
			if ptrs[i].FileID != w.pendingDictPtrs[i].FileID || ptrs[i].Offset != w.pendingDictPtrs[i].Offset {
				return fmt.Errorf(
					"vlog-rewrite: dict batch pointer mismatch idx=%d got=(file=%d,off=%d) want=(file=%d,off=%d)",
					i,
					ptrs[i].FileID,
					ptrs[i].Offset,
					w.pendingDictPtrs[i].FileID,
					w.pendingDictPtrs[i].Offset,
				)
			}
		}
	}
	w.records += n
	w.resetPendingDictBatch()
	return nil
}

func (w *rewriteWriter) flushPendingBatches() error {
	if w == nil {
		return nil
	}
	if err := w.flushPendingBlockBatch(); err != nil {
		return err
	}
	return w.flushPendingDictBatch()
}

func (w *rewriteWriter) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	return w.appendLeafPage(leafPage, false)
}

func (w *rewriteWriter) AppendLeafPageNoDict(leafPage []byte) (page.LeafLogPtr, error) {
	return w.appendLeafPage(leafPage, true)
}

func (w *rewriteWriter) appendLeafPage(leafPage []byte, disableLeafDict bool) (page.LeafLogPtr, error) {
	if w == nil {
		return page.LeafLogPtr{}, errors.New("vlog-rewrite: nil writer")
	}
	rid, err := w.nextRecordRID()
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	return w.appendLeafPageWithRIDCapture(rid, leafPage, nil, disableLeafDict)
}

func (w *rewriteWriter) AppendLeafPageWithStableResources(leafPage []byte) (page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	return w.appendLeafPageWithStableResources(leafPage, false)
}

func (w *rewriteWriter) AppendLeafPageWithStableResourcesNoDict(leafPage []byte) (page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	return w.appendLeafPageWithStableResources(leafPage, true)
}

func (w *rewriteWriter) appendLeafPageWithStableResources(leafPage []byte, disableLeafDict bool) (page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	if w == nil {
		return page.LeafLogPtr{}, nil, errors.New("vlog-rewrite: nil writer")
	}
	capture, err := newRewriteStableOuterLeafCapture(w)
	if err != nil {
		return page.LeafLogPtr{}, nil, err
	}
	rid, err := w.nextRecordRID()
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return page.LeafLogPtr{}, nil, err
	}
	ptr, err := w.appendLeafPageWithRIDCapture(rid, leafPage, capture, disableLeafDict)
	if err == nil {
		err = capture.captureCurrent()
	}
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return page.LeafLogPtr{}, nil, err
	}
	resources, err := capture.freeze([]page.LeafLogPtr{ptr})
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return page.LeafLogPtr{}, nil, err
	}
	return ptr, resources, nil
}

func (w *rewriteWriter) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	return w.appendLeafPages(leafPages, false)
}

func (w *rewriteWriter) AppendLeafPagesNoDict(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	return w.appendLeafPages(leafPages, true)
}

func (w *rewriteWriter) appendLeafPages(leafPages [][]byte, disableLeafDict bool) ([]page.LeafLogPtr, error) {
	if w == nil {
		return nil, errors.New("vlog-rewrite: nil writer")
	}
	if len(leafPages) == 0 {
		return nil, nil
	}
	startRID, err := w.reserveRecordRIDs(len(leafPages))
	if err != nil {
		return nil, err
	}
	return w.appendLeafPagesWithRIDStartCapture(startRID, leafPages, nil, disableLeafDict)
}

func (w *rewriteWriter) AppendLeafPagesWithStableResources(leafPages [][]byte) ([]page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	return w.appendLeafPagesWithStableResources(leafPages, false)
}

func (w *rewriteWriter) AppendLeafPagesWithStableResourcesNoDict(leafPages [][]byte) ([]page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	return w.appendLeafPagesWithStableResources(leafPages, true)
}

func (w *rewriteWriter) appendLeafPagesWithStableResources(leafPages [][]byte, disableLeafDict bool) ([]page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	if w == nil {
		return nil, nil, errors.New("vlog-rewrite: nil writer")
	}
	if len(leafPages) == 0 {
		return nil, nil, nil
	}
	capture, err := newRewriteStableOuterLeafCapture(w)
	if err != nil {
		return nil, nil, err
	}
	startRID, err := w.reserveRecordRIDs(len(leafPages))
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return nil, nil, err
	}
	ptrs, err := w.appendLeafPagesWithRIDStartCapture(startRID, leafPages, capture, disableLeafDict)
	if err == nil {
		err = capture.captureCurrent()
	}
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return nil, nil, err
	}
	resources, err := capture.freeze(ptrs)
	if err != nil {
		err = errors.Join(err, capture.abandon())
		return nil, nil, err
	}
	return ptrs, resources, nil
}

func (w *rewriteWriter) nextRecordRID() (uint64, error) {
	if w == nil {
		return 0, errors.New("vlog-rewrite: nil writer")
	}
	if w.ridAlloc != nil {
		return w.ridAlloc.Next()
	}
	return w.reserveRecordRIDs(1)
}

func (w *rewriteWriter) reserveRecordRIDs(count int) (uint64, error) {
	if w == nil {
		return 0, errors.New("vlog-rewrite: nil writer")
	}
	if count < 0 {
		return 0, fmt.Errorf("value-log rid reserve count must be non-negative")
	}
	if count == 0 {
		return 0, nil
	}
	if w.ridAlloc != nil {
		return w.ridAlloc.Reserve(count)
	}
	if w.nextRID == 0 {
		w.nextRID = 1
	}
	startRID := w.nextRID
	if uint64(count) > ^uint64(0)-startRID {
		return 0, fmt.Errorf("value-log rid space exhausted")
	}
	w.nextRID += uint64(count)
	if w.nextRID == 0 {
		return 0, fmt.Errorf("value-log rid space exhausted")
	}
	return startRID, nil
}

func (w *rewriteWriter) LastLeafPageRecordLength() uint32 {
	if w == nil {
		return 0
	}
	return w.lastLeafRecordLen
}

func (w *rewriteWriter) appendLeafPageWithRID(rid uint64, leafPage []byte) (page.LeafLogPtr, error) {
	return w.appendLeafPageWithRIDCapture(rid, leafPage, nil, false)
}

func (w *rewriteWriter) appendLeafPageWithRIDCapture(rid uint64, leafPage []byte, capture *rewriteStableOuterLeafCapture, disableLeafDict bool) (page.LeafLogPtr, error) {
	if w == nil {
		return page.LeafLogPtr{}, errors.New("vlog-rewrite: nil writer")
	}
	if rid == 0 {
		return page.LeafLogPtr{}, fmt.Errorf("value-log rid space exhausted")
	}
	knownNoValuePtrs := leafPageHasKnownNoValuePtrs(leafPage)
	encodedLeafPage := leafPage
	if w.leafPagesUseCompactPayload() {
		var err error
		var compacted bool
		encodedLeafPage, compacted, err = valuelog.MaybeCompactLeafLogPayloadTo(w.leafCompactScratch[:0], leafPage)
		if err != nil {
			return page.LeafLogPtr{}, err
		}
		if compacted {
			if cap(encodedLeafPage) > page.PageSize*2 {
				w.leafCompactScratch = nil
			} else {
				w.leafCompactScratch = encodedLeafPage[:0]
			}
		}
	}
	if w.leafDir != "" {
		leafPtr, err := w.appendLeafPageSplitCapture(rid, encodedLeafPage, capture, disableLeafDict)
		if err != nil {
			return page.LeafLogPtr{}, err
		}
		return leafPtr.WithKnownNoValuePtrs(knownNoValuePtrs), nil
	}
	if capture != nil {
		return page.LeafLogPtr{}, fmt.Errorf("%w: raw outer-leaf stable capture requires a split leaf log", rootpublication.ErrUnresolvedResource)
	}
	if !disableLeafDict && w.effectiveLeafBlockCompression() && w.leafDictID != 0 && len(w.leafDict) > 0 && rewriteAllowDictForSmallPayload(encodedLeafPage) {
		ptr, err := w.appendSingleValueWithDictClass(rewriteTemplateClassOuterLeaf, w.leafDictID, w.leafDict, rid, encodedLeafPage)
		if err == nil {
			w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
			leafPtr, convErr := page.LeafLogPtrFromValuePtr(ptr)
			if convErr != nil {
				return page.LeafLogPtr{}, convErr
			}
			return leafPtr.WithKnownNoValuePtrs(knownNoValuePtrs), nil
		}
		if !errors.Is(err, valuelog.ErrMissingDict) {
			return page.LeafLogPtr{}, err
		}
	}
	ptr, err := w.appendValueWithDictClass(rewriteTemplateClassOuterLeaf, 0, nil, rid, encodedLeafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
	leafPtr, convErr := page.LeafLogPtrFromValuePtr(ptr)
	if convErr != nil {
		return page.LeafLogPtr{}, convErr
	}
	return leafPtr.WithKnownNoValuePtrs(knownNoValuePtrs), nil
}

func (w *rewriteWriter) appendLeafPagesWithRIDStart(startRID uint64, leafPages [][]byte) ([]page.LeafLogPtr, error) {
	return w.appendLeafPagesWithRIDStartCapture(startRID, leafPages, nil, false)
}

type rewritePreparedLeafBatch struct {
	records         []valuelog.Record
	dictID          uint64
	dict            []byte
	rawPayloadBytes int
}

func cloneRewritePreparedLeafBatch(prepared rewritePreparedLeafBatch) rewritePreparedLeafBatch {
	clone := rewritePreparedLeafBatch{
		records:         make([]valuelog.Record, len(prepared.records)),
		dictID:          prepared.dictID,
		dict:            prepared.dict,
		rawPayloadBytes: prepared.rawPayloadBytes,
	}
	for i := range prepared.records {
		clone.records[i] = valuelog.Record{
			RID:   prepared.records[i].RID,
			Value: append([]byte(nil), prepared.records[i].Value...),
		}
	}
	return clone
}

func (w *rewriteWriter) leafBatchMaxK() int {
	maxK := rewriteLeafLogBatchMaxK
	if w != nil && w.blockBatchMaxKLimit > 0 && w.blockBatchMaxKLimit < maxK {
		maxK = w.blockBatchMaxKLimit
	}
	if maxK < 1 {
		maxK = 1
	}
	return maxK
}

func (w *rewriteWriter) appendLeafPagesWithRIDStartCapture(startRID uint64, leafPages [][]byte, capture *rewriteStableOuterLeafCapture, disableLeafDict bool) ([]page.LeafLogPtr, error) {
	if w == nil {
		return nil, errors.New("vlog-rewrite: nil writer")
	}
	w.lastLeafAppendFrames = 0
	w.lastLeafAppendMaxK = 0
	if len(leafPages) == 0 {
		return nil, nil
	}
	if len(leafPages) == 1 {
		ptr, err := w.appendLeafPageWithRIDCapture(startRID, leafPages[0], capture, disableLeafDict)
		if err != nil {
			return nil, err
		}
		w.lastLeafAppendFrames = 1
		w.lastLeafAppendMaxK = 1
		return []page.LeafLogPtr{ptr}, nil
	}
	leafMaxK := w.leafBatchMaxK()
	if len(leafPages) > leafMaxK {
		if capture != nil && w.leafDir != "" {
			// Capture every chunk's transitive template closure before the first
			// chunk can initialize or mutate the leaf-log namespace.
			preparedBatches := make([]rewritePreparedLeafBatch, 0, (len(leafPages)+leafMaxK-1)/leafMaxK)
			for start := 0; start < len(leafPages); {
				end := start + leafMaxK
				if end > len(leafPages) {
					end = len(leafPages)
				}
				if leafMaxK > 2 && len(leafPages)-end == 1 {
					end--
				}
				prepared, err := w.prepareLeafPageBatch(startRID+uint64(start), leafPages[start:end], capture, disableLeafDict)
				if err != nil {
					return nil, err
				}
				preparedBatches = append(preparedBatches, cloneRewritePreparedLeafBatch(prepared))
				start = end
			}
			ptrs := make([]page.LeafLogPtr, 0, len(leafPages))
			for _, prepared := range preparedBatches {
				chunkPtrs, err := w.appendPreparedLeafPageBatch(prepared, capture)
				if err != nil {
					return nil, err
				}
				start := len(ptrs)
				if start+len(chunkPtrs) <= len(leafPages) {
					stampLeafLogPtrsKnownNoValuePtrs(chunkPtrs, leafPages[start:start+len(chunkPtrs)])
				}
				ptrs = append(ptrs, chunkPtrs...)
			}
			return ptrs, nil
		}
		ptrs := make([]page.LeafLogPtr, 0, len(leafPages))
		totalFrames := 0
		maxFrameK := 0
		for start := 0; start < len(leafPages); start += leafMaxK {
			end := start + leafMaxK
			if end > len(leafPages) {
				end = len(leafPages)
			}
			chunkPtrs, err := w.appendLeafPagesWithRIDStartCapture(startRID+uint64(start), leafPages[start:end], capture, disableLeafDict)
			if err != nil {
				return nil, err
			}
			totalFrames += w.lastLeafAppendFrames
			if w.lastLeafAppendMaxK > maxFrameK {
				maxFrameK = w.lastLeafAppendMaxK
			}
			ptrs = append(ptrs, chunkPtrs...)
		}
		w.lastLeafAppendFrames = totalFrames
		w.lastLeafAppendMaxK = maxFrameK
		return ptrs, nil
	}
	if w.leafDir == "" {
		if capture != nil {
			return nil, fmt.Errorf("%w: raw outer-leaf stable capture requires a split leaf log", rootpublication.ErrUnresolvedResource)
		}
		ptrs := make([]page.LeafLogPtr, len(leafPages))
		for i, leafPage := range leafPages {
			ptr, err := w.appendLeafPageWithRIDCapture(startRID+uint64(i), leafPage, nil, disableLeafDict)
			if err != nil {
				return nil, err
			}
			ptrs[i] = ptr
		}
		w.lastLeafAppendFrames = len(leafPages)
		w.lastLeafAppendMaxK = 1
		return ptrs, nil
	}
	prepared, err := w.prepareLeafPageBatch(startRID, leafPages, capture, disableLeafDict)
	if err != nil {
		return nil, err
	}
	ptrs, err := w.appendPreparedLeafPageBatch(prepared, capture)
	if err != nil {
		return nil, err
	}
	if len(ptrs) == len(leafPages) {
		stampLeafLogPtrsKnownNoValuePtrs(ptrs, leafPages)
	}
	return ptrs, nil
}

func (w *rewriteWriter) prepareLeafPageBatch(startRID uint64, leafPages [][]byte, capture *rewriteStableOuterLeafCapture, disableLeafDict bool) (rewritePreparedLeafBatch, error) {
	var prepared rewritePreparedLeafBatch
	if cap(w.leafBatchRecords) < len(leafPages) {
		w.leafBatchRecords = make([]valuelog.Record, len(leafPages))
	}
	records := w.leafBatchRecords[:len(leafPages)]
	clear(records)
	w.leafCompactArena = w.leafCompactArena[:0]
	rawPayloadBytes := 0
	dictID := uint64(0)
	var dict []byte
	useDict := !disableLeafDict && w.effectiveLeafBlockCompression() && w.leafDictID != 0 && len(w.leafDict) > 0
	if useDict {
		dictID = w.leafDictID
		dict = w.leafDict
	}
	for i, leafPage := range leafPages {
		if len(leafPage) != page.PageSize {
			return prepared, fmt.Errorf("vlog-rewrite: leaf page %d has invalid size: got=%dB want=%dB", i, len(leafPage), page.PageSize)
		}
		encodedLeafPage := leafPage
		if w.leafPagesUseCompactPayload() {
			var err error
			w.leafCompactArena, encodedLeafPage, _, err = valuelog.MaybeAppendCompactLeafLogPayloadTo(w.leafCompactArena, leafPage)
			if err != nil {
				return prepared, err
			}
		}
		if useDict && !rewriteAllowDictForSmallPayload(encodedLeafPage) {
			useDict = false
			dictID = 0
			dict = nil
		}
		records[i] = valuelog.Record{
			RID:   startRID + uint64(i),
			Value: encodedLeafPage,
		}
		rawPayloadBytes += len(encodedLeafPage)
	}
	if useDict {
		for i := range records {
			beforeLen := len(records[i].Value)
			var templateEncoded bool
			dictID, dict, records[i].Value, templateEncoded = w.applyTemplateCompression(rewriteTemplateClassOuterLeaf, dictID, dict, records[i].Value)
			if templateEncoded && capture != nil {
				if err := capture.captureEncodedTemplatePayload(w.templateStore, records[i].Value); err != nil {
					return prepared, err
				}
			}
			rawPayloadBytes += len(records[i].Value) - beforeLen
		}
	} else {
		for i := range records {
			var ignoredDict []byte
			var templateEncoded bool
			dictID, ignoredDict, records[i].Value, templateEncoded = w.applyTemplateCompression(rewriteTemplateClassOuterLeaf, 0, nil, records[i].Value)
			if dictID != 0 || len(ignoredDict) != 0 {
				return prepared, fmt.Errorf("vlog-rewrite: unexpected outer-leaf dict/template state")
			}
			if templateEncoded && capture != nil {
				if err := capture.captureEncodedTemplatePayload(w.templateStore, records[i].Value); err != nil {
					return prepared, err
				}
			}
		}
		rawPayloadBytes = 0
		for i := range records {
			rawPayloadBytes += len(records[i].Value)
		}
	}
	prepared.records = records
	prepared.dictID = dictID
	prepared.dict = dict
	prepared.rawPayloadBytes = rawPayloadBytes
	if capture != nil {
		if err := capture.captureDictionary(context.Background(), prepared.dictID, prepared.dict); err != nil {
			return rewritePreparedLeafBatch{}, err
		}
	}
	return prepared, nil
}

func nextLeafSubBatchEnd(records []valuelog.Record, start, maxK, rawCap int) (end, rawBytes int) {
	if start >= len(records) {
		return start, 0
	}
	limit := len(records)
	if maxK > 0 && start+maxK < limit {
		limit = start + maxK
	}
	if rawCap <= 0 {
		for i := start; i < limit; i++ {
			rawBytes += len(records[i].Value)
		}
		return limit, rawBytes
	}
	end = start
	for end < limit {
		recBytes := len(records[end].Value)
		if end > start && rawBytes+recBytes > rawCap {
			break
		}
		rawBytes += recBytes
		end++
	}
	return end, rawBytes
}

func (w *rewriteWriter) appendPreparedLeafPageBatch(prepared rewritePreparedLeafBatch, capture *rewriteStableOuterLeafCapture) ([]page.LeafLogPtr, error) {
	records := prepared.records
	if w.blockBatchMaxRawCap > 0 && len(records) > 1 && prepared.rawPayloadBytes > w.blockBatchMaxRawCap {
		ptrs := make([]page.LeafLogPtr, 0, len(records))
		leafMaxK := w.leafBatchMaxK()
		for start := 0; start < len(records); {
			end, subRawBytes := nextLeafSubBatchEnd(records, start, leafMaxK, w.blockBatchMaxRawCap)
			subPtrs, err := w.appendPreparedLeafPageBatchSlice(records[start:end], subRawBytes, prepared.dictID, prepared.dict, capture)
			if err != nil {
				return nil, err
			}
			ptrs = append(ptrs, subPtrs...)
			start = end
		}
		return ptrs, nil
	}
	return w.appendPreparedLeafPageBatchSlice(records, prepared.rawPayloadBytes, prepared.dictID, prepared.dict, capture)
}

const (
	leafEmittedRaw uint16 = 1 << iota
	leafEmittedSnappy
	leafEmittedLZ4
	leafEmittedMinLZ
	leafEmittedZSTD
	leafEmittedZSTDByteSplit4
	leafEmittedDictZSTD
	leafEmittedDictLZ4
)

func (w *rewriteWriter) recordEmittedLeafCodec(codec valuelog.BlockCodec, dictID uint64, kept bool) {
	if w == nil {
		return
	}
	if !kept {
		w.emittedLeafCodecMask |= leafEmittedRaw
		return
	}
	if dictID != 0 {
		if codec == valuelog.BlockCodecLZ4 {
			w.emittedLeafCodecMask |= leafEmittedDictLZ4
		} else {
			w.emittedLeafCodecMask |= leafEmittedDictZSTD
		}
		return
	}
	switch codec {
	case valuelog.BlockCodecSnappy:
		w.emittedLeafCodecMask |= leafEmittedSnappy
	case valuelog.BlockCodecLZ4:
		w.emittedLeafCodecMask |= leafEmittedLZ4
	case valuelog.BlockCodecMinLZ:
		w.emittedLeafCodecMask |= leafEmittedMinLZ
	case valuelog.BlockCodecZSTD:
		w.emittedLeafCodecMask |= leafEmittedZSTD
	case valuelog.BlockCodecZSTDByteSplit4:
		w.emittedLeafCodecMask |= leafEmittedZSTDByteSplit4
	default:
		w.emittedLeafCodecMask |= leafEmittedRaw
	}
}

func (w *rewriteWriter) recordEmittedLeafEncodedFrame(body []byte) {
	if w == nil || len(body) < valuelog.FrameHeaderSize {
		return
	}
	flags := body[1]
	if flags&valuelog.FrameFlagCompressed == 0 {
		w.emittedLeafCodecMask |= leafEmittedRaw
		return
	}
	codec := valuelog.BlockCodec(body[3])
	dictID := binary.LittleEndian.Uint64(body[4:12])
	w.recordEmittedLeafCodec(codec, dictID, true)
}

func (w *rewriteWriter) emittedLeafWinnerCodec(fallbackZSTDLevel compresspolicy.ZSTDLevelHint) string {
	if w == nil || w.emittedLeafCodecMask == 0 {
		return ""
	}
	m := w.emittedLeafCodecMask
	if m&(m-1) != 0 {
		return "mixed"
	}
	switch m {
	case leafEmittedRaw:
		return "raw"
	case leafEmittedSnappy:
		return "snappy"
	case leafEmittedLZ4:
		return "lz4"
	case leafEmittedMinLZ:
		return "minlz"
	case leafEmittedZSTD:
		return compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: fallbackZSTDLevel}.Name()
	case leafEmittedZSTDByteSplit4:
		return "zstd_bytesplit4"
	case leafEmittedDictZSTD:
		return "dict_zstd"
	case leafEmittedDictLZ4:
		return "dict_lz4"
	default:
		return "raw"
	}
}

func (w *rewriteWriter) appendPreparedLeafPageBatchSlice(records []valuelog.Record, rawPayloadBytes int, dictID uint64, dict []byte, capture *rewriteStableOuterLeafCapture) ([]page.LeafLogPtr, error) {
	if err := w.ensureLeafWriterCapture(capture); err != nil {
		return nil, err
	}
	if err := w.maybeRotateLeafForEstimateCapture(rewriteDictFrameRecordLen(rawPayloadBytes, len(records)), capture); err != nil {
		return nil, err
	}
	if cap(w.leafBatchValuePtrs) < len(records) {
		w.leafBatchValuePtrs = make([]page.ValuePtr, len(records))
	}
	valuePtrs := w.leafBatchValuePtrs[:len(records)]
	valuePtrs, frameStats, err := w.leafW.AppendFrameWithStatsInto(dictID, dict, records, valuePtrs)
	if err != nil {
		return nil, err
	}
	codec := w.leafBlockCodec
	if codec == 0 {
		codec = w.blockCodec
	}
	if dictID != 0 {
		// rewriteWriter never calls w.leafW.SetDictCodec(LZ4); outer-leaf
		// dictionary frames are always encoded with ZSTD.
		codec = valuelog.BlockCodecZSTD
	}
	w.recordEmittedLeafCodec(codec, dictID, frameStats.Kept)
	if len(valuePtrs) != len(records) {
		return nil, fmt.Errorf("vlog-rewrite: leaf batch pointer count mismatch got=%d want=%d", len(valuePtrs), len(records))
	}
	ptrs := make([]page.LeafLogPtr, len(valuePtrs))
	for i, ptr := range valuePtrs {
		w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
		leafPtr, err := page.LeafLogPtrFromValuePtr(ptr)
		if err != nil {
			return nil, err
		}
		ptrs[i] = leafPtr
	}
	w.records += len(records)
	w.lastLeafAppendFrames++
	if len(records) > w.lastLeafAppendMaxK {
		w.lastLeafAppendMaxK = len(records)
	}
	return ptrs, nil
}

func (w *rewriteWriter) effectiveLeafBlockZSTDLevel() zstd.EncoderLevel {
	if w == nil {
		return zstd.SpeedFastest
	}
	if w.leafBlockZSTDLevel != 0 {
		return w.leafBlockZSTDLevel
	}
	if w.blockZSTDLevel != 0 {
		return w.blockZSTDLevel
	}
	return zstd.SpeedFastest
}

func (w *rewriteWriter) effectiveLeafBlockCompression() bool {
	if w == nil {
		return false
	}
	if w.leafBlockCompressionSet {
		return w.leafBlockCompression
	}
	return w.blockCompression
}

func (w *rewriteWriter) setLeafBlockCompression(enabled bool) {
	if w == nil {
		return
	}
	w.leafBlockCompression = enabled
	w.leafBlockCompressionSet = true
}

func (w *rewriteWriter) newLeafFramePreparer() *valuelog.FramePreparer {
	fp := valuelog.NewFramePreparer()
	leafCodec := w.leafBlockCodec
	if leafCodec == 0 {
		leafCodec = w.blockCodec
	}
	fp.SetBlockCompression(leafCodec, w.effectiveLeafBlockCompression())
	leafZSTDLevel := w.effectiveLeafBlockZSTDLevel()
	fp.SetBlockZSTDLevel(leafZSTDLevel)
	fp.SetDictFrameEncoderOptions(rewriteLeafDictEncoderLevelForZSTD(leafZSTDLevel), true)
	fp.SetDictFastDecode(!w.leafDictDisableFastDecode)
	fp.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
	fp.SetEmitLeafValuePtrSummary(true)
	return fp
}

func (w *rewriteWriter) appendEncodedLeafFrame(body []byte, count int) ([]page.LeafLogPtr, error) {
	if w == nil || w.leafDir == "" {
		return nil, errors.New("vlog-rewrite: missing split leaf writer")
	}
	if err := w.ensureLeafWriterCapture(nil); err != nil {
		return nil, err
	}
	if err := w.maybeRotateLeafForEstimateCapture(int64(valuelog.HeaderSize+len(body)), nil); err != nil {
		return nil, err
	}
	if cap(w.leafBatchValuePtrs) < count {
		w.leafBatchValuePtrs = make([]page.ValuePtr, count)
	}
	valuePtrs, err := w.leafW.AppendEncodedFrameInto(body, count, w.leafBatchValuePtrs[:count])
	if err != nil {
		return nil, err
	}
	w.recordEmittedLeafEncodedFrame(body)
	if len(valuePtrs) != count {
		return nil, fmt.Errorf("vlog-rewrite: leaf batch pointer count mismatch got=%d want=%d", len(valuePtrs), count)
	}
	ptrs := make([]page.LeafLogPtr, len(valuePtrs))
	for i, ptr := range valuePtrs {
		w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
		leafPtr, err := page.LeafLogPtrFromValuePtr(ptr)
		if err != nil {
			return nil, err
		}
		ptrs[i] = leafPtr
	}
	w.records += count
	return ptrs, nil
}

func (w *rewriteWriter) leafPagesUseCompactPayload() bool {
	if w == nil {
		return false
	}
	return w.leafDir != "" && !w.leafDictUseRawPages
}

func (w *rewriteWriter) appendLeafPageSplit(rid uint64, leafPage []byte) (page.LeafLogPtr, error) {
	ptr, err := w.appendLeafPageSplitCapture(rid, leafPage, nil, false)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	return ptr.WithKnownNoValuePtrs(leafPageHasKnownNoValuePtrs(leafPage)), nil
}

func (w *rewriteWriter) appendLeafPageSplitCapture(rid uint64, leafPage []byte, capture *rewriteStableOuterLeafCapture, disableLeafDict bool) (page.LeafLogPtr, error) {
	var dictID uint64
	var dict []byte
	if !disableLeafDict {
		dictID = w.leafDictID
		dict = w.leafDict
	}
	if w.effectiveLeafBlockCompression() && dictID != 0 && len(dict) > 0 && rewriteAllowDictForSmallPayload(leafPage) {
		var templateEncoded bool
		dictID, dict, leafPage, templateEncoded = w.applyTemplateCompression(rewriteTemplateClassOuterLeaf, dictID, dict, leafPage)
		if templateEncoded && capture != nil {
			if err := capture.captureEncodedTemplatePayload(w.templateStore, leafPage); err != nil {
				return page.LeafLogPtr{}, err
			}
		}
		if capture != nil {
			if err := capture.captureDictionary(context.Background(), dictID, dict); err != nil {
				return page.LeafLogPtr{}, err
			}
		}
		if err := w.ensureLeafWriterCapture(capture); err != nil {
			return page.LeafLogPtr{}, err
		}
		if err := w.maybeRotateLeafForEstimateCapture(rewriteDictFrameRecordLen(len(leafPage), 1), capture); err != nil {
			return page.LeafLogPtr{}, err
		}
		var recBuf [1]valuelog.Record
		recBuf[0] = valuelog.Record{RID: rid, Value: leafPage}
		var ptrBuf [1]page.ValuePtr
		ptrsOut, frameStats, err := w.leafW.AppendFrameWithStatsInto(dictID, dict, recBuf[:], ptrBuf[:])
		if err != nil {
			return page.LeafLogPtr{}, err
		}
		ptr := ptrsOut[0]
		w.recordEmittedLeafCodec(valuelog.BlockCodecZSTD, dictID, frameStats.Kept)
		w.records++
		w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
		return page.LeafLogPtrFromValuePtr(ptr)
	}
	var templateEncoded bool
	dictID, dict, leafPage, templateEncoded = w.applyTemplateCompression(rewriteTemplateClassOuterLeaf, 0, nil, leafPage)
	if dictID != 0 || len(dict) != 0 {
		return page.LeafLogPtr{}, fmt.Errorf("vlog-rewrite: unexpected outer-leaf dict/template state")
	}
	if templateEncoded && capture != nil {
		if err := capture.captureEncodedTemplatePayload(w.templateStore, leafPage); err != nil {
			return page.LeafLogPtr{}, err
		}
	}
	if capture != nil {
		if err := capture.captureDictionary(context.Background(), dictID, dict); err != nil {
			return page.LeafLogPtr{}, err
		}
	}
	if err := w.ensureLeafWriterCapture(capture); err != nil {
		return page.LeafLogPtr{}, err
	}
	if err := w.maybeRotateLeafForEstimateCapture(int64(valuelog.HeaderSize+len(leafPage)), capture); err != nil {
		return page.LeafLogPtr{}, err
	}
	var recBuf [1]valuelog.Record
	recBuf[0] = valuelog.Record{RID: rid, Value: leafPage}
	var ptrBuf [1]page.ValuePtr
	ptrsOut, frameStats, err := w.leafW.AppendFrameWithStatsInto(0, nil, recBuf[:], ptrBuf[:])
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	ptr := ptrsOut[0]
	codec := w.leafBlockCodec
	if codec == 0 {
		codec = w.blockCodec
	}
	w.recordEmittedLeafCodec(codec, 0, frameStats.Kept)
	w.records++
	w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
	return page.LeafLogPtrFromValuePtr(ptr)
}

// CurrentValueLogSegment reports the writer's current segment identity.
// This lets commit publication register the segment without directory scans.
func (w *rewriteWriter) CurrentValueLogSegment() (string, uint32, bool) {
	if w == nil {
		return "", 0, false
	}
	if w.leafDir != "" {
		return w.currentLeafValueLogSegment()
	}
	return w.currentPrimaryValueLogSegment()
}

func (w *rewriteWriter) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	path, fileID, ok := w.CurrentValueLogSegment()
	if !ok || path == "" || fileID == 0 {
		return nil, nil
	}
	return []LeafPageLogSegment{{Path: path, FileID: fileID}}, nil
}

func (w *rewriteWriter) currentPrimaryValueLogSegment() (string, uint32, bool) {
	if w == nil {
		return "", 0, false
	}
	if w.currentPath == "" || w.currentFileID == 0 {
		return "", 0, false
	}
	return w.currentPath, w.currentFileID, true
}

func (w *rewriteWriter) currentLeafValueLogSegment() (string, uint32, bool) {
	if w == nil || w.leafCurrentPath == "" || w.leafCurrentFileID == 0 {
		return "", 0, false
	}
	return w.leafCurrentPath, w.leafCurrentFileID, true
}

func (w *rewriteWriter) ensureWriter() error {
	if w.w != nil {
		return nil
	}
	return w.rotate()
}

func (w *rewriteWriter) rotate() error {
	if w.hasPendingBlockBatch() || w.hasPendingDictBatch() {
		if err := w.flushPendingBatches(); err != nil {
			return err
		}
	}
	nextLane := w.lane
	nextSeq := w.seq + 1
	var (
		fileID              uint32
		err                 error
		reservedRecycleLane uint32
		reservedRecycleSeq  uint32
	)
	defer func() {
		if w.seqRecycler != nil && reservedRecycleSeq != 0 {
			w.seqRecycler.Release(reservedRecycleLane, reservedRecycleSeq)
		}
	}()
	for {
		if w.seqRecycler != nil && w.laneRecycle != nil && w.seqRecycler.IsWrapped(nextLane) {
			recLane, recSeq, recOK, recErr := w.laneRecycle(w.exhaustedLanes)
			if recErr != nil {
				return recErr
			}
			if !recOK || recSeq == 0 {
				return valuelog.ErrSegmentIDRange
			}
			fileID, err = valuelog.EncodeFileID(recLane, recSeq)
			if err != nil {
				w.seqRecycler.Release(recLane, recSeq)
				return err
			}
			reservedRecycleLane = recLane
			reservedRecycleSeq = recSeq
			nextLane = recLane
			nextSeq = recSeq
			break
		}
		if nextSeq == 0 {
			err = valuelog.ErrSegmentIDRange
		} else {
			fileID, err = valuelog.EncodeFileID(nextLane, nextSeq)
		}
		if err == nil {
			break
		}
		if !errors.Is(err, valuelog.ErrSegmentIDRange) || (w.laneOverflow == nil && w.laneRecycle == nil) {
			return err
		}
		if w.exhaustedLanes == nil {
			w.exhaustedLanes = make(map[uint32]struct{}, 2)
		}
		w.exhaustedLanes[nextLane] = struct{}{}
		var (
			candLane     uint32
			candStartSeq uint32
			ok           bool
			overflowErr  error
		)
		if w.laneOverflow != nil {
			candLane, candStartSeq, ok, overflowErr = w.laneOverflow(w.exhaustedLanes)
			if overflowErr != nil {
				return overflowErr
			}
		}
		if ok {
			if _, alreadyExhausted := w.exhaustedLanes[candLane]; alreadyExhausted {
				ok = false
			}
		}
		if !ok {
			if w.laneRecycle == nil {
				return err
			}
			recLane, recSeq, recOK, recErr := w.laneRecycle(w.exhaustedLanes)
			if recErr != nil {
				return recErr
			}
			if !recOK || recSeq == 0 {
				return err
			}
			fileID, err = valuelog.EncodeFileID(recLane, recSeq)
			if err != nil {
				if w.seqRecycler != nil {
					w.seqRecycler.Release(recLane, recSeq)
				}
				return err
			}
			reservedRecycleLane = recLane
			reservedRecycleSeq = recSeq
			nextLane = recLane
			nextSeq = recSeq
			break
		}
		if candStartSeq == ^uint32(0) {
			w.exhaustedLanes[candLane] = struct{}{}
			continue
		}
		nextLane = candLane
		nextSeq = candStartSeq + 1
	}
	path := filepath.Join(w.walDir, fmt.Sprintf("value-l%d-%06d.log", nextLane, nextSeq))
	hideID := func() {
		if w.hideUnpublishedManager != nil {
			w.hideUnpublishedManager.HideUnpublishedSegment(fileID)
			w.hiddenUnpublishedIDs = append(w.hiddenUnpublishedIDs, fileID)
		}
	}
	if w.w == nil {
		hideID()
		writer, err := valuelog.NewWriterWithMetadata(path, fileID, w.stableResourcePins.MetadataOwner())
		if err != nil {
			if w.hideUnpublishedManager != nil && len(w.hiddenUnpublishedIDs) > 0 {
				w.hiddenUnpublishedIDs = w.hiddenUnpublishedIDs[:len(w.hiddenUnpublishedIDs)-1]
				w.hideUnpublishedManager.UnhideUnpublishedSegment(fileID)
			}
			return err
		}
		writer.SetBlockCompression(w.blockCodec, w.blockCompression)
		writer.SetBlockZSTDLevel(w.blockZSTDLevel)
		if w.valueDictDisableFastDecode {
			writer.SetDictFrameEncoderOptions(w.blockZSTDLevel, true)
			writer.SetDictFastDecode(false)
		}
		writer.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
		writer.SetCipher(w.cipher)
		w.w = writer
		w.lane = nextLane
		w.seq = nextSeq
		w.currentPath = path
		w.currentFileID = fileID
		w.currentIdentity = rootpublication.StableIdentity{}
		if err := w.noteCreatedSegment(path, fileID, w.w); err != nil {
			fallbackIdentity, fallbackIdentityErr := w.w.StableIdentity()
			cleanupErr := w.w.Close()
			if cleanupErr == nil {
				w.w = nil
			}
			var rmErr error
			if fallbackIdentityErr != nil {
				cleanupErr = joinOriginalWriterCleanup(cleanupErr, fallbackIdentityErr)
			} else if fallbackIdentity == (rootpublication.StableIdentity{}) {
				cleanupErr = joinOriginalWriterCleanup(cleanupErr, errors.Join(
					fmt.Errorf("%w: unpublished rewrite segment %d missing identity", rootpublication.ErrResourceConflict, fileID),
					ErrRecoveryRequired,
				))
			} else {
				rmErr = removeUnpublishedRewriteSegmentChecked(path, fileID, fallbackIdentity)
			}
			if rmErr != nil && !os.IsNotExist(rmErr) {
				cleanupErr = joinOriginalWriterCleanup(cleanupErr, rmErr)
			} else if fallbackIdentityErr == nil && fallbackIdentity != (rootpublication.StableIdentity{}) {
				if w.hideUnpublishedManager != nil && len(w.hiddenUnpublishedIDs) > 0 {
					w.hiddenUnpublishedIDs = w.hiddenUnpublishedIDs[:len(w.hiddenUnpublishedIDs)-1]
					w.hideUnpublishedManager.UnhideUnpublishedSegment(fileID)
				}
				w.currentPath = ""
				w.currentFileID = 0
				w.currentIdentity = rootpublication.StableIdentity{}
			}
			return joinOriginalWriterCleanup(err, cleanupErr)
		}
		w.currentIdentity = w.createdSegments[len(w.createdSegments)-1].identity
		return nil
	}
	hideID()
	if err := w.w.RotateTo(path, fileID); err != nil {
		return err
	}
	w.w.SetBlockCompression(w.blockCodec, w.blockCompression)
	w.w.SetBlockZSTDLevel(w.blockZSTDLevel)
	if w.valueDictDisableFastDecode {
		w.w.SetDictFrameEncoderOptions(w.blockZSTDLevel, true)
		w.w.SetDictFastDecode(false)
	}
	w.w.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
	w.lane = nextLane
	w.seq = nextSeq
	w.currentPath = path
	w.currentFileID = fileID
	w.currentIdentity = rootpublication.StableIdentity{}
	if err := w.noteCreatedSegment(path, fileID, w.w); err != nil {
		return err
	}
	w.currentIdentity = w.createdSegments[len(w.createdSegments)-1].identity
	return nil
}

func (w *rewriteWriter) ensureLeafWriter() error {
	return w.ensureLeafWriterCapture(nil)
}

func (w *rewriteWriter) ensureLeafWriterCapture(capture *rewriteStableOuterLeafCapture) error {
	if w == nil {
		return errors.New("vlog-rewrite: nil writer")
	}
	if w.leafDir == "" {
		return w.ensureWriter()
	}
	if w.leafW != nil {
		if capture != nil {
			if w.stableRegistryErr != nil {
				return w.stableRegistryErr
			}
			if w.stableResourcePins == nil {
				return fmt.Errorf("%w: raw outer-leaf writer lacks the DB-scoped pin registry", rootpublication.ErrUnresolvedResource)
			}
			if err := w.leafW.CertifyStableCreationNamespace(); err != nil {
				return err
			}
		}
		return nil
	}
	return w.rotateLeafCapture(capture)
}

func (w *rewriteWriter) maybeRotateLeafForEstimate(estimate int64) error {
	return w.maybeRotateLeafForEstimateCapture(estimate, nil)
}

func (w *rewriteWriter) maybeRotateLeafForEstimateCapture(estimate int64, capture *rewriteStableOuterLeafCapture) error {
	if w == nil || w.leafW == nil {
		return nil
	}
	if w.maxSize <= 0 {
		return nil
	}
	if estimate < 0 {
		estimate = 0
	}
	if w.leafW.Size() == 0 {
		return nil
	}
	if w.leafW.Size()+estimate <= w.maxSize {
		return nil
	}
	return w.rotateLeafCapture(capture)
}

func (w *rewriteWriter) nextLeafSeq() (uint32, error) {
	if w == nil {
		return 0, errors.New("vlog-rewrite: nil writer")
	}
	if w.leafSeqAllocator != nil {
		seq, err := w.leafSeqAllocator.ReserveLeafPageLogSequence(w.leafSeq)
		if err != nil {
			return 0, err
		}
		w.leafSeq = seq
		return seq, nil
	}
	nextSeq := w.leafSeq + 1
	if w.seqRecycler != nil && w.seqRecycler.ShouldRecycle(w.leafLane, w.leafSeq) {
		recSeq, _, err := w.seqRecycler.Reserve(w.leafLane, w.leafSeq)
		if err != nil {
			if errors.Is(err, valuelog.ErrSegmentIDRange) {
				return 0, fmt.Errorf("vlog-rewrite: leaf log sequence space exhausted")
			}
			return 0, err
		}
		if w.onRecycledLeaf != nil {
			if rawID, encErr := valuelog.EncodeSegmentID(w.leafLane, recSeq); encErr == nil {
				w.onRecycledLeaf(rawID)
			}
		}
		w.leafSeq = recSeq
		return recSeq, nil
	}
	if nextSeq <= w.leafSeq {
		return 0, fmt.Errorf("vlog-rewrite: leaf log sequence space exhausted")
	}
	w.leafSeq = nextSeq
	return nextSeq, nil
}

func (w *rewriteWriter) rotateLeaf() error {
	return w.rotateLeafCapture(nil)
}

type rewriteLeafRotationCaptureFunc func(*valuelog.Writer, string, uint32, bool) (bool, error)

func (w *rewriteWriter) rotateLeafCapture(capture *rewriteStableOuterLeafCapture) error {
	var captureRotation rewriteLeafRotationCaptureFunc
	if capture != nil {
		captureRotation = capture.captureRotation
	}
	return w.rotateLeafCaptureWith(captureRotation)
}

func (w *rewriteWriter) rotateLeafCaptureWith(capture rewriteLeafRotationCaptureFunc) (retErr error) {
	var rotationErr error
	nextSeq, err := w.nextLeafSeq()
	if err != nil {
		return err
	}
	fileID, err := valuelog.EncodeFileID(w.leafLane, nextSeq)
	path := ""
	if err == nil {
		path = filepath.Join(w.leafDir, fmt.Sprintf("value-l%d-%06d.log", w.leafLane, nextSeq))
	}
	defer func() {
		if releaser, ok := w.leafSeqAllocator.(interface{ ReleaseLeafPageLogSequence(uint32) }); ok {
			releaser.ReleaseLeafPageLogSequence(nextSeq)
		} else if w.seqRecycler != nil {
			w.seqRecycler.Release(w.leafLane, nextSeq)
		}
		if retErr != nil {
			// Clear recycled leaf marker only when no segment file exists on disk.
			// Installed files keep their marker until manifest registration clears it.
			fileAbsent := path == ""
			if !fileAbsent {
				if _, statErr := os.Lstat(path); os.IsNotExist(statErr) {
					fileAbsent = true
				}
			}
			if fileAbsent {
				if forgetter, ok := w.leafSeqAllocator.(interface{ ForgetRecycledLeafPageLogSequence(uint32) }); ok {
					forgetter.ForgetRecycledLeafPageLogSequence(nextSeq)
				} else if w.onAbortedLeaf != nil {
					if rawID, encErr := valuelog.EncodeSegmentID(w.leafLane, nextSeq); encErr == nil {
						w.onAbortedLeaf(rawID)
					}
				}
			}
		}
	}()
	if err != nil {
		return err
	}
	var (
		directWriterFile       *os.File
		expectedDirectIdentity rootpublication.StableIdentity
	)
	if w.leafDirectDest {
		if capture != nil {
			return fmt.Errorf("%w: direct-destination packed leaf writer cannot certify raw outer-leaf authority", rootpublication.ErrUnresolvedResource)
		}
		if w.leafDirectDestCreate == nil {
			return fmt.Errorf("%w: direct-destination packed leaf writer lacks segment creator", rootpublication.ErrUnresolvedResource)
		}
		if w.leafW != nil {
			if err := w.leafW.Sync(); err != nil {
				return err
			}
			if err := w.leafW.Close(); err != nil {
				return err
			}
			w.leafW = nil
		}
		directWriterFile, expectedDirectIdentity, err = w.leafDirectDestCreate(path, fileID)
		if err != nil {
			return err
		}
	}
	if w.leafW == nil {
		var writer *valuelog.Writer
		if w.leafDirectDest {
			writer, err = valuelog.NewStagingWriterFromFileWithMetadata(path, directWriterFile, fileID, w.stableResourcePins.MetadataOwner())
		} else if w.leafStaging {
			if capture != nil {
				return fmt.Errorf("%w: staging leaf writer cannot certify raw outer-leaf authority", rootpublication.ErrUnresolvedResource)
			}
			writer, err = valuelog.NewStagingWriterWithMetadata(path, fileID, w.stableResourcePins.MetadataOwner())
		} else if w.stableResourcePins != nil {
			writer, err = valuelog.NewWriterWithStableResourcePinRegistry(path, fileID, w.stableResourcePins)
		} else {
			writer, err = valuelog.NewWriterWithMetadata(path, fileID, w.stableResourcePins.MetadataOwner())
		}
		if err != nil {
			return err
		}
		if w.leafDirectDest {
			writerIdentity, idErr := writer.StableIdentity()
			if idErr != nil || !rootpublication.SamePhysicalIdentity(writerIdentity, expectedDirectIdentity) {
				if idErr == nil {
					idErr = fmt.Errorf("%w: direct-destination packed writer identity mismatch", rootpublication.ErrResourceConflict)
				}
				return joinOriginalWriterCleanup(idErr, writer.Close())
			}
		}
		leafCodec := w.leafBlockCodec
		if leafCodec == 0 {
			leafCodec = w.blockCodec
		}
		writer.SetBlockCompression(leafCodec, w.effectiveLeafBlockCompression())
		leafZSTDLevel := w.effectiveLeafBlockZSTDLevel()
		writer.SetBlockZSTDLevel(leafZSTDLevel)
		writer.SetDictFrameEncoderOptions(rewriteLeafDictEncoderLevelForZSTD(leafZSTDLevel), true)
		writer.SetDictFastDecode(!w.leafDictDisableFastDecode)
		writer.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
		writer.SetCipher(w.cipher)
		w.leafW = writer
		w.leafSeq = nextSeq
		if err := w.noteCreatedSegment(path, fileID, w.leafW); err != nil {
			cleanupErr := w.leafW.Close()
			if cleanupErr == nil {
				w.leafW = nil
			}
			return joinOriginalWriterCleanup(err, cleanupErr)
		}
		w.leafCurrentPath = path
		w.leafCurrentFileID = fileID
		return nil
	}
	if capture == nil {
		if err := w.leafW.RotateTo(path, fileID); err != nil {
			return err
		}
	} else {
		installed, err := capture(w.leafW, path, fileID, true)
		if err != nil && !installed {
			return err
		}
		rotationErr = err
	}
	leafCodec := w.leafBlockCodec
	if leafCodec == 0 {
		leafCodec = w.blockCodec
	}
	w.leafW.SetBlockCompression(leafCodec, w.effectiveLeafBlockCompression())
	leafZSTDLevel := w.effectiveLeafBlockZSTDLevel()
	w.leafW.SetBlockZSTDLevel(leafZSTDLevel)
	w.leafW.SetDictFrameEncoderOptions(rewriteLeafDictEncoderLevelForZSTD(leafZSTDLevel), true)
	w.leafW.SetDictFastDecode(!w.leafDictDisableFastDecode)
	w.leafW.SetKeepPolicy(w.keepIoNsPerByte, w.keepEncodeNsRaw, w.keepSafetyMargin)
	w.leafSeq = nextSeq
	if err := w.noteCreatedSegment(path, fileID, w.leafW); err != nil {
		return errors.Join(rotationErr, err)
	}
	w.leafCurrentPath = path
	w.leafCurrentFileID = fileID
	return rotationErr
}

func (w *rewriteWriter) setRuntimeBlockCodec(codec valuelog.BlockCodec, enabled bool, zstdLevel zstd.EncoderLevel) error {
	if w == nil {
		return nil
	}
	if w.blockCodec == codec && w.blockCompression == enabled && w.blockZSTDLevel == zstdLevel {
		return nil
	}
	if w.hasPendingBlockBatch() {
		if err := w.flushPendingBlockBatch(); err != nil {
			return err
		}
	}
	w.blockCodec = codec
	w.blockCompression = enabled
	w.blockZSTDLevel = zstdLevel
	if w.w != nil {
		w.w.SetBlockCompression(codec, enabled)
		w.w.SetBlockZSTDLevel(zstdLevel)
		if w.valueDictDisableFastDecode {
			w.w.SetDictFrameEncoderOptions(zstdLevel, true)
			w.w.SetDictFastDecode(false)
		}
	}
	return nil
}

func (w *rewriteWriter) setRuntimeLeafEncodingProfile(prof leafPackEncodingProfile) {
	if w == nil {
		return
	}
	zstdLevel := zstdEncoderLevelFromPolicy(prof.zstdLevel)
	if w.leafBlockCodec == prof.codec &&
		w.leafBlockCompressionSet &&
		w.leafBlockCompression == prof.blockCompression &&
		w.leafBlockZSTDLevel == zstdLevel &&
		w.leafDictDisableFastDecode == prof.disableDictFastDecode {
		return
	}
	w.leafBlockCodec = prof.codec
	w.setLeafBlockCompression(prof.blockCompression)
	w.leafBlockZSTDLevel = zstdLevel
	w.leafDictDisableFastDecode = prof.disableDictFastDecode
	if w.leafW != nil {
		w.leafW.SetBlockCompression(prof.codec, prof.blockCompression)
		w.leafW.SetBlockZSTDLevel(zstdLevel)
		w.leafW.SetDictFrameEncoderOptions(rewriteLeafDictEncoderLevelForZSTD(zstdLevel), true)
		w.leafW.SetDictFastDecode(!prof.disableDictFastDecode)
	}
}

func applyLeafEncodingProfileToPreparer(fp *valuelog.FramePreparer, prof leafPackEncodingProfile) {
	if fp == nil {
		return
	}
	zstdLevel := zstdEncoderLevelFromPolicy(prof.zstdLevel)
	fp.SetBlockCompression(prof.codec, prof.blockCompression)
	fp.SetBlockZSTDLevel(zstdLevel)
	fp.SetDictFrameEncoderOptions(rewriteLeafDictEncoderLevelForZSTD(zstdLevel), true)
	fp.SetDictFastDecode(!prof.disableDictFastDecode)
}

func (w *rewriteWriter) SetKeepPolicy(ioNsPerStoredByte, encodeNsPerRawByte, safetyMargin float64) {
	if w == nil {
		return
	}
	w.keepIoNsPerByte = ioNsPerStoredByte
	w.keepEncodeNsRaw = encodeNsPerRawByte
	w.keepSafetyMargin = safetyMargin
	if w.w != nil {
		w.w.SetKeepPolicy(ioNsPerStoredByte, encodeNsPerRawByte, safetyMargin)
	}
	if w.leafW != nil {
		w.leafW.SetKeepPolicy(ioNsPerStoredByte, encodeNsPerRawByte, safetyMargin)
	}
}

func (w *rewriteWriter) SetLeafDict(dictID uint64, dict []byte) {
	w.SetLeafDictMode(dictID, dict, false)
}

func (w *rewriteWriter) SetLeafDictMode(dictID uint64, dict []byte, useRawPages bool) {
	if w == nil {
		return
	}
	if dictID == 0 || len(dict) == 0 {
		w.leafDictID = 0
		w.leafDict = nil
		w.leafDictUseRawPages = false
		return
	}
	w.leafDictID = dictID
	w.leafDict = append(w.leafDict[:0], dict...)
	w.leafDictUseRawPages = useRawPages
}

func (w *rewriteWriter) SetValueDictMode(dictID uint64, dict []byte) {
	if w == nil {
		return
	}
	if dictID == 0 || len(dict) == 0 {
		w.valueDictID = 0
		w.valueDict = nil
		return
	}
	w.valueDictID = dictID
	w.valueDict = append(w.valueDict[:0], dict...)
}

func (w *rewriteWriter) SetTemplateCompression(mode template.Mode, cfg template.Config, store template.Store) {
	if w == nil {
		return
	}
	w.closeTemplateCompression()
	w.templateMode = mode
	w.templateStore = store
	w.templateCfg = template.NormalizeConfig(cfg)
	if mode == template.TemplateOff || store == nil {
		return
	}
	w.templateEngineValue = template.NewEngine(w.templateCfg)
	w.templateEngineOuterLeaf = template.NewEngine(w.templateCfg)
}

func (w *rewriteWriter) closeTemplateCompression() {
	if w == nil {
		return
	}
	if w.templateEngineValue != nil {
		w.templateEngineValue.Close()
		w.templateEngineValue = nil
	}
	if w.templateEngineOuterLeaf != nil {
		w.templateEngineOuterLeaf.Close()
		w.templateEngineOuterLeaf = nil
	}
}

func (w *rewriteWriter) templateEngineForClass(class rewriteTemplateClass) *template.Engine {
	if w == nil {
		return nil
	}
	switch class {
	case rewriteTemplateClassOuterLeaf:
		return w.templateEngineOuterLeaf
	default:
		return w.templateEngineValue
	}
}

func (w *rewriteWriter) applyTemplateCompression(class rewriteTemplateClass, dictID uint64, dict []byte, value []byte) (uint64, []byte, []byte, bool) {
	if w == nil {
		return dictID, dict, value, false
	}
	originalLen := len(value)
	engine := w.templateEngineForClass(class)
	switch w.templateMode {
	case template.TemplateOnly:
		if engine == nil || w.templateStore == nil {
			return dictID, dict, value, false
		}
		dictID = 0
		dict = nil
	case template.TemplatePrepass:
		if engine == nil || w.templateStore == nil {
			return dictID, dict, value, false
		}
		// Keep dict path active and template-encode first.
	case template.TemplateOff:
		return dictID, dict, value, false
	default:
		return dictID, dict, value, false
	}
	templateEncoded := false
	w.templateAttempts++
	w.templateInBytes += int64(originalLen)
	switch class {
	case rewriteTemplateClassOuterLeaf:
		w.templateOuterLeafAttempts++
		w.templateOuterLeafInBytes += int64(originalLen)
	default:
		w.templatePointerAttempts++
		w.templatePointerInBytes += int64(originalLen)
	}
	if payload, ok := engine.Encode(nil, value, w.templateStore); ok && len(payload) > 0 {
		value = payload
		templateEncoded = true
		w.templateKept++
		switch class {
		case rewriteTemplateClassOuterLeaf:
			w.templateOuterLeafKept++
		default:
			w.templatePointerKept++
		}
	}
	switch class {
	case rewriteTemplateClassOuterLeaf:
		w.templateOuterLeafOutBytes += int64(len(value))
	default:
		w.templatePointerOutBytes += int64(len(value))
	}
	w.templateOutBytes += int64(len(value))
	return dictID, dict, value, templateEncoded
}

func parseTemplateReasonSnapshot(snapshot map[string]string) map[string]uint64 {
	if len(snapshot) == 0 {
		return nil
	}
	out := make(map[string]uint64)
	for key, value := range snapshot {
		if !strings.HasPrefix(key, "reason.") {
			continue
		}
		reason := strings.TrimPrefix(key, "reason.")
		if reason == "" {
			continue
		}
		n, err := strconv.ParseUint(value, 10, 64)
		if err != nil || n == 0 {
			continue
		}
		out[reason] = n
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func copyTemplateReasonMap(in map[string]uint64) map[string]uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]uint64, len(in))
	for k, v := range in {
		if v == 0 {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (w *rewriteWriter) templateClassReasonCounts(class rewriteTemplateClass) map[string]uint64 {
	if w == nil {
		return nil
	}
	engine := w.templateEngineForClass(class)
	if engine == nil {
		return nil
	}
	return parseTemplateReasonSnapshot(engine.StatsSnapshot())
}

func (w *rewriteWriter) appendRaw(raw []byte, length uint32) (page.ValuePtr, error) {
	if err := w.ensureWriter(); err != nil {
		return page.ValuePtr{}, err
	}
	if err := w.flushPendingBatches(); err != nil {
		return page.ValuePtr{}, err
	}
	if w.maxSize > 0 && w.w.Size()+int64(len(raw)) > w.maxSize {
		wasNonEmpty := w.w.Size() > 0
		prevIdx := len(w.createdSegments) - 1
		if err := w.rotate(); err != nil {
			return page.ValuePtr{}, err
		}
		if wasNonEmpty && prevIdx >= 0 && prevIdx < len(w.createdSegments) {
			w.createdSegments[prevIdx].rotatedForMaxSize = true
		}
	}
	w.noteCurrentSegmentRecordEstimate(int64(len(raw)))
	ptr, err := w.w.AppendRawRecord(raw, length)
	if err != nil {
		return page.ValuePtr{}, err
	}
	w.records++
	return ptr, nil
}

func (w *rewriteWriter) appendValue(rid uint64, value []byte) (page.ValuePtr, error) {
	if w.blockCompression && w.valueDictID != 0 && len(w.valueDict) > 0 {
		return w.appendValueWithDictClass(rewriteTemplateClassPointerValue, w.valueDictID, w.valueDict, rid, value)
	}
	return w.appendValueWithDictClass(rewriteTemplateClassPointerValue, 0, nil, rid, value)
}

func (w *rewriteWriter) appendRawUnencodedValue(rid uint64, value []byte) (page.ValuePtr, error) {
	if err := w.ensureWriter(); err != nil {
		return page.ValuePtr{}, err
	}
	if err := w.flushPendingBatches(); err != nil {
		return page.ValuePtr{}, err
	}
	if err := w.maybeRotateForEstimate(int64(valuelog.HeaderSize + len(value))); err != nil {
		return page.ValuePtr{}, err
	}
	if w.blockCompression {
		w.w.SetBlockCompression(w.blockCodec, false)
		defer w.w.SetBlockCompression(w.blockCodec, true)
	}
	ptr, err := w.w.Append(0, nil, rid, value)
	if err != nil {
		return page.ValuePtr{}, err
	}
	w.records++
	return ptr, nil
}

func (w *rewriteWriter) appendSingleValueWithDict(dictID uint64, dict []byte, rid uint64, value []byte) (page.ValuePtr, error) {
	return w.appendSingleValueWithDictClass(rewriteTemplateClassPointerValue, dictID, dict, rid, value)
}

func (w *rewriteWriter) appendSingleValueWithDictClass(class rewriteTemplateClass, dictID uint64, dict []byte, rid uint64, value []byte) (page.ValuePtr, error) {
	if err := w.ensureWriter(); err != nil {
		return page.ValuePtr{}, err
	}
	dictID, dict, value, _ = w.applyTemplateCompression(class, dictID, dict, value)
	if err := w.flushPendingBatches(); err != nil {
		return page.ValuePtr{}, err
	}
	if err := w.maybeRotateForEstimate(rewriteDictFrameRecordLen(len(value), 1)); err != nil {
		return page.ValuePtr{}, err
	}
	ptr, err := w.w.Append(dictID, dict, rid, value)
	if err != nil {
		return page.ValuePtr{}, err
	}
	w.records++
	return ptr, nil
}

func (w *rewriteWriter) appendValueWithDict(dictID uint64, dict []byte, rid uint64, value []byte) (page.ValuePtr, error) {
	return w.appendValueWithDictClass(rewriteTemplateClassPointerValue, dictID, dict, rid, value)
}

func (w *rewriteWriter) blockBatchMaxRawBytes() int {
	limit := rewriteBlockBatchMaxRawBytes
	if w != nil && (w.blockCodec == valuelog.BlockCodecZSTD || w.blockCodec == valuelog.BlockCodecZSTDByteSplit4) {
		limit = rewriteBlockBatchZSTDMaxRawBytes
	}
	if w != nil && w.blockBatchMaxRawCap > 0 && w.blockBatchMaxRawCap < limit {
		limit = w.blockBatchMaxRawCap
	}
	return limit
}

func (w *rewriteWriter) frameRawLimit(class rewriteTemplateClass, limit int) int {
	if class == rewriteTemplateClassPointerValue && w.coldValueFrameCap > 0 {
		return min(limit, w.coldValueFrameCap)
	}
	return limit
}

func (w *rewriteWriter) appendBlockValue(class rewriteTemplateClass, rid uint64, value []byte) (page.ValuePtr, error) {
	if err := w.flushPendingDictBatch(); err != nil {
		return page.ValuePtr{}, err
	}
	maxK := rewriteBlockBatchMaxK
	if w != nil && w.blockBatchMaxKLimit > 0 && w.blockBatchMaxKLimit < maxK {
		maxK = w.blockBatchMaxKLimit
	}
	if w != nil && w.segmentValueBatchMaxKLimit > 0 && w.segmentValueBatchMaxKLimit < maxK {
		maxK = w.segmentValueBatchMaxKLimit
	}
	if maxK < 1 {
		maxK = 1
	}
	if maxK > valuelog.MaxFrameK {
		maxK = valuelog.MaxFrameK
	}
	maxRawBytes := w.frameRawLimit(class, w.blockBatchMaxRawBytes())
	if w.hasPendingBlockBatch() &&
		(len(w.pendingBlockRecords) >= maxK || w.pendingBlockRaw+len(value) > maxRawBytes) {
		if err := w.flushPendingBlockBatch(); err != nil {
			return page.ValuePtr{}, err
		}
	}
	if !w.hasPendingBlockBatch() {
		if err := w.maybeRotateForEstimate(rewriteDictFrameRecordLen(len(value), 1)); err != nil {
			return page.ValuePtr{}, err
		}
		w.pendingBlockStart = w.w.Size()
		w.pendingBlockRaw = 0
		w.pendingBlockRecords = w.pendingBlockRecords[:0]
		w.pendingBlockPtrs = w.pendingBlockPtrs[:0]
	}

	projectedK := len(w.pendingBlockRecords) + 1
	projectedRaw := w.pendingBlockRaw + len(value)
	if w.maxSize > 0 &&
		w.pendingBlockStart+rewriteDictFrameRecordLen(projectedRaw, projectedK) > w.maxSize &&
		len(w.pendingBlockRecords) > 0 {
		if err := w.flushPendingBlockBatch(); err != nil {
			return page.ValuePtr{}, err
		}
		if err := w.maybeRotateForEstimate(rewriteDictFrameRecordLen(len(value), 1)); err != nil {
			return page.ValuePtr{}, err
		}
		w.pendingBlockStart = w.w.Size()
		w.pendingBlockRaw = 0
	}

	valueStart := len(w.pendingBlockArena)
	w.pendingBlockArena = append(w.pendingBlockArena, value...)
	ownedValue := w.pendingBlockArena[valueStart:]
	w.pendingBlockRecords = append(w.pendingBlockRecords, valuelog.Record{
		RID:   rid,
		Value: ownedValue,
	})
	w.pendingBlockRaw += len(ownedValue)
	w.noteCurrentSegmentRecordEstimate(rewriteDictFrameRecordLen(len(ownedValue), 1))
	subIndex := len(w.pendingBlockRecords) - 1
	ptr := page.ValuePtr{
		Offset: uint64(w.pendingBlockStart + 4),
		Length: page.ValuePtrMarkGrouped(0, uint8(subIndex)),
		FileID: w.w.FileID(),
	}
	w.pendingBlockPtrs = append(w.pendingBlockPtrs, ptr)
	if len(w.pendingBlockRecords) >= maxK || w.pendingBlockRaw >= maxRawBytes {
		if err := w.flushPendingBlockBatch(); err != nil {
			return page.ValuePtr{}, err
		}
	}
	return ptr, nil
}

func (w *rewriteWriter) appendValueWithDictClass(class rewriteTemplateClass, dictID uint64, dict []byte, rid uint64, value []byte) (page.ValuePtr, error) {
	if err := w.ensureWriter(); err != nil {
		return page.ValuePtr{}, err
	}
	dictID, dict, value, _ = w.applyTemplateCompression(class, dictID, dict, value)
	if dictID == 0 || len(dict) == 0 {
		if w.blockCompression {
			return w.appendBlockValue(class, rid, value)
		}
		if err := w.flushPendingDictBatch(); err != nil {
			return page.ValuePtr{}, err
		}
		if err := w.maybeRotateForEstimate(int64(valuelog.HeaderSize + len(value))); err != nil {
			return page.ValuePtr{}, err
		}
		ptr, err := w.w.Append(0, nil, rid, value)
		if err != nil {
			return page.ValuePtr{}, err
		}
		w.records++
		return ptr, nil
	}

	if err := w.flushPendingBlockBatch(); err != nil {
		return page.ValuePtr{}, err
	}
	// Flush when dict stream changes or when the pending batch has reached the
	// target grouped-frame width.
	if w.hasPendingDictBatch() && w.pendingDictID != dictID {
		if err := w.flushPendingDictBatch(); err != nil {
			return page.ValuePtr{}, err
		}
	}
	maxRawBytes := w.frameRawLimit(class, rewriteBlockBatchZSTDMaxRawBytes)
	maxK := rewriteDictBatchMaxK
	if maxK < 1 {
		maxK = 1
	}
	if maxK > valuelog.MaxFrameK {
		maxK = valuelog.MaxFrameK
	}
	if w.hasPendingDictBatch() &&
		(len(w.pendingDictRecords) >= maxK || w.pendingDictRaw+len(value) > maxRawBytes) {
		if err := w.flushPendingDictBatch(); err != nil {
			return page.ValuePtr{}, err
		}
	}

	if !w.hasPendingDictBatch() {
		if err := w.maybeRotateForEstimate(rewriteDictFrameRecordLen(len(value), 1)); err != nil {
			return page.ValuePtr{}, err
		}
		w.pendingDictID = dictID
		w.pendingDict = dict
		w.pendingDictStart = w.w.Size()
		w.pendingDictRaw = 0
		w.pendingDictRecords = w.pendingDictRecords[:0]
		w.pendingDictPtrs = w.pendingDictPtrs[:0]
	}

	// Keep each pending grouped dict frame within the segment size cap so
	// predicted pointers remain anchored to this segment.
	projectedK := len(w.pendingDictRecords) + 1
	projectedRaw := w.pendingDictRaw + len(value)
	if w.maxSize > 0 &&
		w.pendingDictStart+rewriteDictFrameRecordLen(projectedRaw, projectedK) > w.maxSize &&
		len(w.pendingDictRecords) > 0 {
		if err := w.flushPendingDictBatch(); err != nil {
			return page.ValuePtr{}, err
		}
		if err := w.maybeRotateForEstimate(rewriteDictFrameRecordLen(len(value), 1)); err != nil {
			return page.ValuePtr{}, err
		}
		w.pendingDictID = dictID
		w.pendingDict = dict
		w.pendingDictStart = w.w.Size()
		w.pendingDictRaw = 0
	}

	valueStart := len(w.pendingDictArena)
	w.pendingDictArena = append(w.pendingDictArena, value...)
	ownedValue := w.pendingDictArena[valueStart:]
	w.pendingDictRecords = append(w.pendingDictRecords, valuelog.Record{
		RID:   rid,
		Value: ownedValue,
	})
	w.pendingDictRaw += len(ownedValue)
	w.noteCurrentSegmentRecordEstimate(rewriteDictFrameRecordLen(len(ownedValue), 1))
	subIndex := len(w.pendingDictRecords) - 1
	ptr := page.ValuePtr{
		Offset: uint64(w.pendingDictStart + 4),
		Length: page.ValuePtrMarkGrouped(0, uint8(subIndex)),
		FileID: w.w.FileID(),
	}
	w.pendingDictPtrs = append(w.pendingDictPtrs, ptr)
	if len(w.pendingDictRecords) >= maxK || w.pendingDictRaw >= maxRawBytes {
		if err := w.flushPendingDictBatch(); err != nil {
			return page.ValuePtr{}, err
		}
	}
	return ptr, nil
}

func (w *rewriteWriter) Sync() error {
	if w == nil {
		return nil
	}
	if err := w.flushPendingBatches(); err != nil {
		return err
	}
	if w.w == nil {
		if w.leafW == nil {
			return nil
		}
		return w.leafW.Sync()
	}
	if err := w.w.Sync(); err != nil {
		return err
	}
	if w.leafW != nil {
		return w.leafW.Sync()
	}
	return nil
}

func (w *rewriteWriter) Flush() error {
	if w == nil {
		return nil
	}
	if err := w.flushPendingBatches(); err != nil {
		return err
	}
	if w.w == nil {
		if w.leafW == nil {
			return nil
		}
		return w.leafW.Flush()
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	if w.leafW != nil {
		return w.leafW.Flush()
	}
	return nil
}

func (w *rewriteWriter) Close() error {
	if w == nil {
		return nil
	}
	defer w.closeTemplateCompression()
	if err := w.flushPendingBatches(); err != nil {
		return err
	}
	var err error
	if w.w != nil {
		actual := w.w.Close()
		if actual == nil {
			w.w = nil
		}
		err = joinOriginalWriterCleanup(err, actual)
	}
	if w.leafW != nil {
		actual := w.leafW.Close()
		if actual == nil {
			w.leafW = nil
		}
		err = joinOriginalWriterCleanup(err, actual)
	}
	return err
}

func (w *rewriteWriter) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	if w == nil || len(sealedRawFileIDs) == 0 || w.leafW == nil {
		return nil
	}
	rawID, ok := rawLeafGenerationFileID(w.leafCurrentFileID)
	if !ok {
		return nil
	}
	if _, sealed := sealedRawFileIDs[rawID]; !sealed {
		return nil
	}
	if err := w.flushPendingBatches(); err != nil {
		return err
	}
	if err := w.leafW.Sync(); err != nil {
		return err
	}
	if err := w.leafW.Close(); err != nil {
		return err
	}
	w.leafW = nil
	w.leafCurrentPath = ""
	w.leafCurrentFileID = 0
	return nil
}

func (w *rewriteWriter) createdFileIDs() ([]uint32, error) {
	if w != nil {
		if err := w.flushPendingBatches(); err != nil {
			return nil, err
		}
	}
	if w == nil || len(w.createdIDs) == 0 {
		return nil, nil
	}
	return w.createdIDs[:len(w.createdIDs):len(w.createdIDs)], nil
}

func removeUnpublishedRewriteSegmentChecked(path string, fileID uint32, expected rootpublication.StableIdentity) error {
	if expected != (rootpublication.StableIdentity{}) {
		file, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		actual, identityErr := rootpublication.StableIdentityFromFile(file)
		closeErr := file.Close()
		if identityErr != nil || closeErr != nil {
			return errors.Join(identityErr, closeErr)
		}
		if !rootpublication.SamePhysicalIdentity(actual, expected) {
			return errors.Join(
				fmt.Errorf("%w: unpublished rewrite segment %d path was rebound", rootpublication.ErrResourceConflict, fileID),
				ErrRecoveryRequired,
			)
		}
	}
	return removeUnpublishedRewriteSegment(path)
}

func cleanupUnpublishedRewriteWriter(w *rewriteWriter) error {
	return cleanupUnpublishedRewriteWriterExcluding(w, nil)
}

func cleanupUnpublishedRewriteWriterWithRegistered(w *rewriteWriter, mgr *valuelog.Manager, registered []rewriteCreatedSegment) error {
	if w == nil {
		return nil
	}
	var cleanupErr error
	if w.currentPath != "" && w.currentIdentity == (rootpublication.StableIdentity{}) && w.w != nil {
		if ident, err := w.w.StableIdentity(); err != nil {
			cleanupErr = joinOriginalWriterCleanup(cleanupErr, err)
		} else {
			w.currentIdentity = ident
		}
	}
	if w.w != nil {
		cleanupErr = joinOriginalWriterCleanup(cleanupErr, w.w.Close())
		w.w = nil
	}
	if w.leafW != nil {
		cleanupErr = joinOriginalWriterCleanup(cleanupErr, w.leafW.Close())
		w.leafW = nil
	}
	w.closeTemplateCompression()
	var removeErr error
	var skipRemove map[string]struct{}
	if mgr != nil && len(registered) > 0 {
		skipRemove = make(map[string]struct{}, len(registered))
		for _, prev := range registered {
			if prev.path != "" {
				// Mark registered paths handled so direct unlink below never
				// deletes a segment out from under mgr, even if manager
				// removal refuses (e.g. pinned or identity conflict).
				skipRemove[filepath.Clean(prev.path)] = struct{}{}
			}
			prevErr := mgr.RemoveSegmentExpectedIdentity(prev.fileID, prev.identity)
			removeErr = joinNonNilErrors(removeErr, prevErr)
			if prevErr == nil && w != nil && w.onAbortedLeaf != nil {
				if prev.path == "" {
					if rawID := page.ValueLogSegmentID(prev.fileID); rawID != 0 {
						w.onAbortedLeaf(rawID)
					}
				} else if _, statErr := os.Lstat(prev.path); os.IsNotExist(statErr) {
					if rawID := page.ValueLogSegmentID(prev.fileID); rawID != 0 {
						w.onAbortedLeaf(rawID)
					}
				}
			}
		}
	}
	return joinNonNilErrors(joinOriginalWriterCleanup(cleanupErr, cleanupUnpublishedRewriteWriterExcluding(w, skipRemove)), removeErr)
}

func cleanupUnpublishedRewriteWriterExcluding(w *rewriteWriter, skipRemove map[string]struct{}) error {
	if w == nil {
		return nil
	}
	created := append([]rewriteCreatedSegment(nil), w.createdSegments...)
	w.pendingBlockRecords = w.pendingBlockRecords[:0]
	w.pendingBlockPtrs = w.pendingBlockPtrs[:0]
	w.pendingBlockDst = w.pendingBlockDst[:0]
	w.pendingBlockArena = w.pendingBlockArena[:0]
	w.pendingBlockRaw = 0
	w.pendingDictRecords = w.pendingDictRecords[:0]
	w.pendingDictPtrs = w.pendingDictPtrs[:0]
	w.pendingDictDst = w.pendingDictDst[:0]
	w.pendingDictArena = w.pendingDictArena[:0]
	w.pendingDictRaw = 0
	w.leafBatchRecords = w.leafBatchRecords[:0]
	w.leafBatchValuePtrs = w.leafBatchValuePtrs[:0]
	createdPaths := make(map[string]struct{}, len(created))
	for _, seg := range created {
		if seg.path != "" {
			createdPaths[filepath.Clean(seg.path)] = struct{}{}
		}
	}
	currentPath := w.currentPath
	currentFileID := w.currentFileID
	currentIdentity := w.currentIdentity
	needCurrentCleanup := false
	if currentPath != "" {
		if _, already := createdPaths[filepath.Clean(currentPath)]; !already {
			needCurrentCleanup = true
		}
	}
	var currentIdentityErr error
	if needCurrentCleanup && currentIdentity == (rootpublication.StableIdentity{}) && w.w != nil {
		currentIdentity, currentIdentityErr = w.w.StableIdentity()
	}
	var cleanupErr error
	if w.w != nil {
		cleanupErr = joinOriginalWriterCleanup(cleanupErr, w.w.Close())
		w.w = nil
	}
	if w.leafW != nil {
		cleanupErr = joinOriginalWriterCleanup(cleanupErr, w.leafW.Close())
		w.leafW = nil
	}
	w.closeTemplateCompression()
	removedPaths := make(map[string]struct{}, len(created)+len(skipRemove)+1)
	for path := range skipRemove {
		removedPaths[path] = struct{}{}
	}
	for _, seg := range created {
		if seg.path == "" {
			continue
		}
		cleanPath := filepath.Clean(seg.path)
		if _, already := removedPaths[cleanPath]; already {
			continue
		}
		removedPaths[cleanPath] = struct{}{}
		if err := removeUnpublishedRewriteSegmentChecked(seg.path, seg.fileID, seg.identity); err != nil && !os.IsNotExist(err) {
			cleanupErr = joinOriginalWriterCleanup(cleanupErr, err)
		}
	}
	if needCurrentCleanup {
		if currentIdentityErr != nil {
			cleanupErr = joinOriginalWriterCleanup(cleanupErr, currentIdentityErr)
		} else if currentIdentity == (rootpublication.StableIdentity{}) {
			cleanupErr = joinOriginalWriterCleanup(cleanupErr, errors.Join(
				fmt.Errorf("%w: unpublished rewrite segment %d missing identity", rootpublication.ErrResourceConflict, currentFileID),
				ErrRecoveryRequired,
			))
		} else if err := removeUnpublishedRewriteSegmentChecked(currentPath, currentFileID, currentIdentity); err != nil && !os.IsNotExist(err) {
			cleanupErr = joinOriginalWriterCleanup(cleanupErr, err)
		}
	}
	w.unhideUnpublishedSegments()
	return cleanupErr
}

func (w *rewriteWriter) unhideUnpublishedSegments() {
	if w == nil || w.hideUnpublishedManager == nil || len(w.hiddenUnpublishedIDs) == 0 {
		return
	}
	for _, id := range w.hiddenUnpublishedIDs {
		w.hideUnpublishedManager.UnhideUnpublishedSegment(id)
	}
	w.hiddenUnpublishedIDs = nil
}

func (w *rewriteWriter) createdSegmentsSnapshot() ([]rewriteCreatedSegment, error) {
	if w != nil {
		if err := w.flushPendingBatches(); err != nil {
			return nil, err
		}
	}
	if w == nil || len(w.createdSegments) == 0 {
		return nil, nil
	}
	return append([]rewriteCreatedSegment(nil), w.createdSegments...), nil
}

// flushedLeafPhysicalBytes returns the total flushed physical on-disk bytes
// across all outer-leaf segments created by w. Callers must flush or sync w
// before calling this helper so buffered bytes are reflected.
func (w *rewriteWriter) flushedLeafPhysicalBytes() (int64, error) {
	if w == nil || len(w.createdSegments) == 0 {
		return 0, nil
	}
	var total int64
	for _, seg := range w.createdSegments {
		if seg.fileID == 0 {
			continue
		}
		laneID, _ := valuelog.DecodeFileID(seg.fileID)
		if laneID != rewriteLeafLogLaneID {
			continue
		}
		if w.leafW != nil && seg.fileID == w.leafCurrentFileID {
			if n := w.leafW.Size(); n > 0 {
				total += n
				continue
			}
		}
		if seg.path == "" {
			continue
		}
		info, err := os.Stat(seg.path)
		if err != nil {
			return 0, err
		}
		total += info.Size()
	}
	return total, nil
}

func (w *rewriteWriter) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	if w != nil {
		if err := w.flushPendingBatches(); err != nil {
			return nil, err
		}
	}
	if w == nil || w.createdSegmentsPublishIdx >= len(w.createdSegments) {
		return nil, nil
	}
	created := w.createdSegments[w.createdSegmentsPublishIdx:]
	out := make([]LeafPageLogSegment, 0, len(created))
	for _, seg := range created {
		if seg.path == "" || seg.fileID == 0 {
			continue
		}
		out = append(out, LeafPageLogSegment{Path: seg.path, FileID: seg.fileID})
	}
	return out, nil
}

func (w *rewriteWriter) MarkLeafPageLogSegmentsRegistered(segments []LeafPageLogSegment) {
	if w == nil || len(segments) == 0 || w.createdSegmentsPublishIdx >= len(w.createdSegments) {
		return
	}
	registered := make(map[uint32]struct{}, len(segments))
	for _, seg := range segments {
		if seg.FileID == 0 {
			continue
		}
		registered[seg.FileID] = struct{}{}
	}
	if len(registered) == 0 {
		return
	}
	idx := w.createdSegmentsPublishIdx
	for idx < len(w.createdSegments) {
		if _, ok := registered[w.createdSegments[idx].fileID]; !ok {
			break
		}
		idx++
	}
	w.createdSegmentsPublishIdx = idx
}

type segmentPromotionCacheEntry struct {
	decision compresspolicy.PromotionDecision
	geometry valuelog.FrameGeometryDecision
	counters compresspolicy.BoundedDecisionCounters
	probed   bool
}

type rewriteDictAdmissionKey struct {
	fileID uint32
	dictID uint64
}

type rewriteIterator struct {
	inner          iteratorWithEntry
	ptrMap         map[recordKey]recordLoc
	vlogs          *valuelog.Set
	writer         *rewriteWriter
	readValue      func(page.ValuePtr) ([]byte, error)
	readValueBatch func([]page.ValuePtr, [][]byte) ([][]byte, error)
	dictLookup     valuelog.DictLookup
	err            error
	cached         bool
	val            []byte
	ptr            page.ValuePtr
	revision       page.EntryRevision
	flags          byte
	policyFrame    *rewritePolicyFrameScratch

	preferredDictByFile map[uint32]uint64
	preferredDictGlobal uint64
	dictCache           map[uint64]rewriteDictCacheEntry
	rawOnly             bool
	disableDict         bool
	enforceTargetCodec  bool
	enforceFrameRawCap  bool
	intent              compresspolicy.Intent
	baseDecision        compresspolicy.Decision
	baseBlockCodec      valuelog.BlockCodec
	segmentPromotions   map[uint32]segmentPromotionCacheEntry
	dictAdmissionCache  map[rewriteDictAdmissionKey]bool
}

type rewritePolicyFrameScratch struct {
	ptrs   [valuelog.MaxFrameK]page.ValuePtr
	values [valuelog.MaxFrameK][]byte
	arena  []byte
}

type iteratorWithEntry interface {
	Valid() bool
	Next()
	UnsafeKey() []byte
	UnsafeEntry() (val []byte, ptr page.ValuePtr, flags byte)
	IsDeleted() bool
	UnsafeValue() []byte
	Key() []byte
	Value() []byte
	KeyCopy(dst []byte) []byte
	ValueCopy(dst []byte) []byte
	Error() error
	Close() error
	Domain() (start, end []byte)
	Seek(key []byte)
}

type recordKey struct {
	fileID uint32
	offset uint64
	subIdx uint8
}

type recordLoc struct {
	fileID uint32
	offset uint64
	length uint32
}

type rewriteDictCacheEntry struct {
	bytes []byte
	ok    bool
}

func (it *rewriteIterator) ensure() {
	if it.cached || it.err != nil {
		return
	}
	if !it.inner.Valid() {
		return
	}
	val, ptr, flags, revision := iterator.UnsafeEntryWithRevision(it.inner)
	if flags&node.FlagPointer != 0 {
		newPtr, err := it.rewritePtr(ptr)
		if err != nil {
			it.err = err
			return
		}
		ptr = newPtr
	}
	it.val = val
	it.ptr = ptr
	it.revision = revision
	it.flags = flags
	it.cached = true
}

func (it *rewriteIterator) rewritePtr(ptr page.ValuePtr) (page.ValuePtr, error) {
	if !page.IsValueLogFileID(ptr.FileID) {
		return page.ValuePtr{}, fmt.Errorf("vlog-rewrite: expected value log pointer, got file %d", ptr.FileID)
	}
	if it.ptrMap == nil {
		it.ptrMap = make(map[recordKey]recordLoc)
	}
	key := recordKey{
		fileID: ptr.FileID,
		offset: ptr.Offset,
		subIdx: page.ValuePtrSubIndex(ptr),
	}
	if cached, ok := it.ptrMap[key]; ok {
		return page.ValuePtr{
			Offset: cached.offset,
			FileID: cached.fileID,
			Length: cached.length,
		}, nil
	}
	f := it.vlogs.Files[ptr.FileID]
	if f == nil || f.File == nil {
		return page.ValuePtr{}, fmt.Errorf("vlog-rewrite: missing segment for pointer file=%d offset=%d length=%d", ptr.FileID, ptr.Offset, ptr.Length)
	}
	raw, err := readRawRecord(f.File, ptr)
	if err != nil {
		return page.ValuePtr{}, err
	}
	var (
		frameHeader valuelog.FrameHeader
		rids        []uint64
		offsets     []uint32
		payload     []byte
	)
	if len(raw) >= valuelog.HeaderSize {
		frameHeader, rids, offsets, payload, err = valuelog.DecodeFrame(raw[valuelog.HeaderSize:])
		if err == nil && !it.disableDict {
			it.notePreferredDictID(ptr.FileID, frameHeader.DictID)
			if frameHeader.DictID != 0 && it.readValue != nil {
				// Warm decode path and dict lookup for this source segment so later
				// block frames can opportunistically reuse the observed dictionary.
				if _, readErr := it.readValue(ptr); readErr != nil && !errors.Is(readErr, valuelog.ErrMissingDict) {
					return page.ValuePtr{}, readErr
				}
			}
		}
	}
	newPtr := page.ValuePtr{}
	var ok bool
	if (frameHeader.Flags&valuelog.FrameFlagEncrypted != 0 || (it.writer != nil && it.writer.cipher != nil)) && it.readValue != nil {
		val, readErr := it.readValue(ptr)
		if readErr != nil {
			return page.ValuePtr{}, readErr
		}
		rid, ridErr := it.writer.nextRecordRID()
		if ridErr != nil {
			return page.ValuePtr{}, ridErr
		}
		emitRaw := it.rawOnly
		if !it.rawOnly {
			var cfgErr error
			emitRaw, cfgErr = it.configureWriterForSegment(ptr.FileID)
			if cfgErr != nil {
				return page.ValuePtr{}, cfgErr
			}
		}
		if !emitRaw && it.writer.blockCompression {
			newPtr, err = it.writer.appendValue(rid, val)
		} else {
			newPtr, err = it.writer.appendRawUnencodedValue(rid, val)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		it.ptrMap[key] = recordLoc{
			offset: newPtr.Offset,
			fileID: newPtr.FileID,
			length: newPtr.Length,
		}
		return newPtr, nil
	}
	if !it.rawOnly {
		var reencoded page.ValuePtr
		// Enforce hard structural policy violations (GoalOff, disallowed dict,
		// K/rawCap bounds) before opportunistic dict reuse so disabled-dict or
		// GoalOff policies never retain compressed/dict frames.
		if it.frameViolatesHardTargetPolicy(frameHeader, offsets) {
			reencoded, ok, err = it.reencodeFrameForTargetPolicy(ptr, len(raw)-4, frameHeader, rids, offsets)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		if !ok {
			reencoded, ok, err = it.reencodeGroupedDictFrame(ptr, frameHeader, rids)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		if !ok {
			reencoded, ok, err = it.reencodeGroupedBlockFrameWithDict(ptr, frameHeader, rids, offsets)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		if !ok {
			reencoded, ok, err = it.reencodeSingleRecord(ptr, frameHeader, rids, offsets, payload)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		if !ok {
			reencoded, ok, err = it.reencodeFrameForTargetPolicy(ptr, len(raw)-4, frameHeader, rids, offsets)
		}
		if err != nil {
			return page.ValuePtr{}, err
		}
		if ok {
			newPtr = reencoded
		}
	} else if it.enforceFrameRawCap && it.frameExceedsRawCap(frameHeader, offsets) {
		newPtr, ok, err = it.rewriteFrameRecords(ptr, len(raw)-4, frameHeader, rids, offsets, true)
		if err != nil {
			return page.ValuePtr{}, err
		}
	}
	if !ok {
		newPtr, err = it.writer.appendRaw(raw, ptr.Length)
		if err != nil {
			return page.ValuePtr{}, err
		}
		if frameHeader.K > 0 && int(frameHeader.K) <= valuelog.MaxFrameK && len(offsets) == int(frameHeader.K)+1 {
			recordLenHint := page.ValuePtrRecordLength(page.ValuePtr{Length: newPtr.Length})
			for i := 0; i < int(frameHeader.K); i++ {
				subPtr := page.ValuePtr{
					Offset: newPtr.Offset,
					FileID: newPtr.FileID,
					Length: page.ValuePtrMarkGrouped(recordLenHint, uint8(i)),
				}
				it.ptrMap[recordKey{
					fileID: ptr.FileID,
					offset: ptr.Offset,
					subIdx: uint8(i),
				}] = recordLoc{
					fileID: subPtr.FileID,
					offset: subPtr.Offset,
					length: subPtr.Length,
				}
			}
			if cached, ok := it.ptrMap[key]; ok {
				return page.ValuePtr{
					Offset: cached.offset,
					FileID: cached.fileID,
					Length: cached.length,
				}, nil
			}
		}
	}
	it.ptrMap[key] = recordLoc{fileID: newPtr.FileID, offset: newPtr.Offset, length: newPtr.Length}
	return page.ValuePtr{
		Offset: newPtr.Offset,
		FileID: newPtr.FileID,
		Length: newPtr.Length,
	}, nil
}

func (it *rewriteIterator) segmentPromotionEntry(fileID uint32) segmentPromotionCacheEntry {
	if it == nil || fileID == 0 || it.vlogs == nil {
		return segmentPromotionCacheEntry{}
	}
	if entry, ok := it.segmentPromotions[fileID]; ok {
		return entry
	}
	f := it.vlogs.Files[fileID]
	rwDec, probed, err := evaluateValueLogFileRewriteCompetition(context.Background(), f, it.intent, it.intent.Stream)
	if err != nil {
		probed = false
	}
	entry := segmentPromotionCacheEntry{
		decision: rwDec.Promotion,
		geometry: rwDec.Geometry,
		counters: rwDec.Counters,
		probed:   probed,
	}
	if it.segmentPromotions == nil {
		it.segmentPromotions = make(map[uint32]segmentPromotionCacheEntry)
	}
	it.segmentPromotions[fileID] = entry
	return entry
}

func (it *rewriteIterator) segmentPromotion(fileID uint32) (compresspolicy.PromotionDecision, bool) {
	entry := it.segmentPromotionEntry(fileID)
	return entry.decision, entry.probed
}

func (it *rewriteIterator) dictAdmittedForFile(fileID uint32, dictID uint64, dict []byte) bool {
	if it == nil || it.disableDict || dictID == 0 || len(dict) == 0 {
		return false
	}
	if !compresspolicy.AllowsDict(it.intent) {
		return false
	}
	key := rewriteDictAdmissionKey{fileID: fileID, dictID: dictID}
	if admitted, ok := it.dictAdmissionCache[key]; ok {
		return admitted
	}
	if it.dictAdmissionCache == nil {
		it.dictAdmissionCache = make(map[rewriteDictAdmissionKey]bool)
	}
	segPromo, probed := it.segmentPromotion(fileID)
	if probed && segPromo.Incompressible {
		it.dictAdmissionCache[key] = false
		return false
	}
	if it.vlogs == nil {
		it.dictAdmissionCache[key] = true
		return true
	}
	f := it.vlogs.Files[fileID]
	if f == nil {
		it.dictAdmissionCache[key] = true
		return true
	}
	r := f.ReaderAt()
	size := fileSize(f)
	if r == nil || size <= 0 {
		it.dictAdmissionCache[key] = true
		return true
	}
	samples, err := valuelog.SampleSegmentPayloadsContext(context.Background(), r, size, dictHoldoutMaxSamples, dictHoldoutMaxRawBytes)
	if err != nil || len(samples) == 0 {
		// If the segment only contains dict frames (no plain block frames to
		// sample), preserve existing dictionary re-encoding rather than
		// dropping a pre-existing valid dict without evidence.
		it.dictAdmissionCache[key] = true
		return true
	}
	_, targetCodec, targetLevel, _ := compresspolicy.PromotionTarget(it.intent)
	dictLevel := targetLevel
	if entry := it.segmentPromotionEntry(fileID); entry.probed && compresspolicy.IsZSTDCodec(entry.decision.TargetCodec) {
		dictLevel = entry.decision.TargetZSTDLevel
	}
	adm := verifyDictAdmissionOnSamplesForCohort(it.intent, dict, samples, targetCodec, zstdEncoderLevelFromPolicy(targetLevel), rewriteDictEncoderLevelFromCandidate(dictLevel), size, false)
	it.dictAdmissionCache[key] = adm.Admit
	return adm.Admit
}

func (it *rewriteIterator) frameExceedsRawCap(frameHeader valuelog.FrameHeader, offsets []uint32) bool {
	if it == nil || it.writer == nil || it.writer.blockBatchMaxRawCap <= 0 {
		return false
	}
	return frameHeader.K > 1 && len(offsets) == int(frameHeader.K)+1 && int(offsets[len(offsets)-1]) > it.writer.blockBatchMaxRawCap
}

func (it *rewriteIterator) frameViolatesHardTargetPolicy(frameHeader valuelog.FrameHeader, offsets []uint32) bool {
	if it == nil || it.writer == nil || it.rawOnly {
		return false
	}
	isCompressed := frameHeader.Flags&valuelog.FrameFlagCompressed != 0
	hasDict := frameHeader.DictID != 0
	if it.enforceFrameRawCap && !hasDict && it.frameExceedsRawCap(frameHeader, offsets) {
		return true
	}
	if !it.baseDecision.Enabled {
		return isCompressed || hasDict
	}
	if it.disableDict && hasDict {
		return true
	}
	if !it.enforceTargetCodec {
		return false
	}
	if it.writer.blockBatchMaxKLimit > 0 && int(frameHeader.K) > it.writer.blockBatchMaxKLimit {
		return true
	}
	if it.writer.blockBatchMaxRawCap > 0 && len(offsets) > 1 && int(offsets[len(offsets)-1]) > it.writer.blockBatchMaxRawCap {
		return true
	}
	return false
}

func intentHasExplicitBlockCodecPin(intent compresspolicy.Intent) bool {
	return intent.Goal == compresspolicy.GoalAuto &&
		intent.Override.HasMode &&
		intent.Override.Mode == compresspolicy.ModeBlock &&
		intent.Override.HasBlockCodec
}

func (it *rewriteIterator) hasExplicitBlockCodecPin() bool {
	return it != nil && intentHasExplicitBlockCodecPin(it.intent)
}

func (it *rewriteIterator) configureWriterForSegment(fileID uint32) (emitRaw bool, err error) {
	if it == nil || it.writer == nil {
		return false, nil
	}
	if !it.baseDecision.Enabled {
		it.writer.segmentValueBatchMaxKLimit = 0
		return true, it.writer.setRuntimeBlockCodec(valuelog.BlockCodecNone, false, zstd.SpeedFastest)
	}
	entry := it.segmentPromotionEntry(fileID)
	segPromo, probed := entry.decision, entry.probed
	if !probed || it.hasExplicitBlockCodecPin() {
		it.writer.segmentValueBatchMaxKLimit = 0
		codec := it.baseDecision.Codec
		if codec == valuelog.BlockCodecNone {
			codec = it.baseBlockCodec
		}
		if codec == valuelog.BlockCodecNone {
			codec = it.writer.blockCodec
		}
		return false, it.writer.setRuntimeBlockCodec(codec, true, zstdEncoderLevelFromPolicy(it.baseDecision.ZSTDLevel))
	}
	it.writer.segmentValueBatchMaxKLimit = entry.geometry.K
	switch segPromo.Action {
	case compresspolicy.PromotionUpgrade:
		return false, it.writer.setRuntimeBlockCodec(segPromo.TargetCodec, true, zstdEncoderLevelFromPolicy(segPromo.TargetZSTDLevel))
	case compresspolicy.PromotionKeepMinLZ:
		return false, it.writer.setRuntimeBlockCodec(valuelog.BlockCodecMinLZ, true, zstd.SpeedFastest)
	case compresspolicy.PromotionEmitRaw:
		return true, it.writer.setRuntimeBlockCodec(valuelog.BlockCodecNone, false, zstd.SpeedFastest)
	default:
		codec := segPromo.TargetCodec
		if codec == valuelog.BlockCodecNone {
			codec = it.baseDecision.Codec
		}
		level := zstdEncoderLevelFromPolicy(it.baseDecision.ZSTDLevel)
		return false, it.writer.setRuntimeBlockCodec(codec, true, level)
	}
}

func (it *rewriteIterator) frameViolatesTargetPolicy(fileID uint32, frameHeader valuelog.FrameHeader, offsets []uint32) bool {
	if it == nil || it.writer == nil || it.rawOnly {
		return false
	}
	isCompressed := frameHeader.Flags&valuelog.FrameFlagCompressed != 0
	hasDict := frameHeader.DictID != 0
	if it.enforceFrameRawCap && it.frameExceedsRawCap(frameHeader, offsets) {
		return true
	}
	if !it.baseDecision.Enabled {
		return isCompressed || hasDict
	}
	if it.disableDict && hasDict {
		return true
	}
	if it.enforceTargetCodec {
		if it.writer.blockBatchMaxKLimit > 0 && int(frameHeader.K) > it.writer.blockBatchMaxKLimit {
			return true
		}
		if it.writer.blockBatchMaxRawCap > 0 && len(offsets) > 1 && int(offsets[len(offsets)-1]) > it.writer.blockBatchMaxRawCap {
			return true
		}
	}
	if hasDict {
		return false
	}
	if !it.hasExplicitBlockCodecPin() {
		segPromo, probed := it.segmentPromotion(fileID)
		if probed {
			switch segPromo.Action {
			case compresspolicy.PromotionEmitRaw:
				// Emit raw when segment is empirically incompressible so reads
				// do not waste decode CPU on non-shrinking compressed frames.
				return isCompressed
			case compresspolicy.PromotionKeepMinLZ:
				if isCompressed && valuelog.BlockCodec(frameHeader.Reserved) == valuelog.BlockCodecMinLZ {
					return false
				}
				// Under explicit target enforcement (e.g. GoalReadLatency),
				// downgrade non-MinLZ compressed frames to MinLZ.
				return it.enforceTargetCodec
			case compresspolicy.PromotionUpgrade:
				if !isCompressed {
					return true
				}
				curCodec := valuelog.BlockCodec(frameHeader.Reserved)
				if curCodec != segPromo.TargetCodec {
					return true
				}
				// Cold ZSTD -> ZSTD@Better upgrade approved empirically by
				// EvaluateSegmentPromotion.
				if compresspolicy.IsZSTDCodec(curCodec) &&
					it.intent.Tier == compresspolicy.TierColdCompact &&
					segPromo.TargetZSTDLevel == compresspolicy.ZSTDLevelBetter {
					return true
				}
				return false
			case compresspolicy.PromotionKeepCurrent:
				return false
			}
		}
	}
	if !it.enforceTargetCodec {
		return false
	}
	targetCodec := it.baseDecision.Codec
	if targetCodec == valuelog.BlockCodecNone {
		targetCodec = it.baseBlockCodec
	}
	if targetCodec == valuelog.BlockCodecNone {
		targetCodec = it.writer.blockCodec
	}
	return !isCompressed || valuelog.BlockCodec(frameHeader.Reserved) != targetCodec
}

func (it *rewriteIterator) reencodeFrameForTargetPolicy(ptr page.ValuePtr, recordLen int, frameHeader valuelog.FrameHeader, rids []uint64, offsets []uint32) (page.ValuePtr, bool, error) {
	if it == nil || it.writer == nil || it.readValue == nil {
		return page.ValuePtr{}, false, nil
	}
	if !it.frameViolatesTargetPolicy(ptr.FileID, frameHeader, offsets) {
		return page.ValuePtr{}, false, nil
	}
	k := int(frameHeader.K)
	if k <= 0 || k > valuelog.MaxFrameK || k > len(rids) || k > 255 {
		return page.ValuePtr{}, false, nil
	}
	emitRaw, err := it.configureWriterForSegment(ptr.FileID)
	if err != nil {
		return page.ValuePtr{}, false, err
	}
	return it.rewriteFrameRecords(ptr, recordLen, frameHeader, rids, offsets, emitRaw)
}

func (it *rewriteIterator) rewriteFrameRecords(ptr page.ValuePtr, recordLen int, frameHeader valuelog.FrameHeader, rids []uint64, offsets []uint32, emitRaw bool) (page.ValuePtr, bool, error) {
	if it == nil || it.writer == nil || it.readValue == nil {
		return page.ValuePtr{}, false, nil
	}
	k := int(frameHeader.K)
	if k <= 0 || k > valuelog.MaxFrameK || k > len(rids) || k > 255 {
		return page.ValuePtr{}, false, nil
	}
	var (
		values [][]byte
		err    error
	)
	if k > 1 && it.readValueBatch != nil && len(offsets) == k+1 && offsets[k] <= rewriteBlockBatchMaxRawBytes {
		if it.policyFrame == nil {
			it.policyFrame = &rewritePolicyFrameScratch{}
		}
		scratch := it.policyFrame
		if rawLen := int(offsets[k]); cap(scratch.arena) < rawLen {
			scratch.arena = make([]byte, rawLen, max(rawLen, min(2*cap(scratch.arena), rewriteBlockBatchMaxRawBytes)))
		}
		arena := scratch.arena[:offsets[k]]
		if recordLen > int(page.ValuePtrGroupedMaxRecordLen) {
			recordLen = 0
		}
		ptrs, dst := scratch.ptrs[:k], scratch.values[:k]
		defer clear(dst)
		for i := range ptrs {
			ptrs[i] = page.ValuePtr{FileID: ptr.FileID, Offset: ptr.Offset, Length: page.ValuePtrMarkGrouped(uint32(recordLen), uint8(i))}
			dst[i] = arena[offsets[i]:offsets[i]:offsets[i+1]]
		}
		// The batch reader validates and decodes the physical record once,
		// copying its values into the caller-owned scratch. The writer copies
		// any values it queues before the next source frame reuses the arena.
		values, err = it.readValueBatch(ptrs, dst)
		if err != nil {
			return page.ValuePtr{}, false, err
		}
	}
	for i := 0; i < k; i++ {
		var value []byte
		if values != nil {
			value = values[i]
		} else {
			src := ptr
			if k > 1 {
				src.Length = page.ValuePtrMarkGrouped(0, uint8(i))
			}
			value, err = it.readValue(src)
			if err != nil {
				return page.ValuePtr{}, false, err
			}
		}
		var dst page.ValuePtr
		if !emitRaw && it.writer.blockCompression {
			dst, err = it.writer.appendValueWithDict(0, nil, rids[i], value)
		} else {
			dst, err = it.writer.appendRawUnencodedValue(rids[i], value)
		}
		if err != nil {
			return page.ValuePtr{}, false, err
		}
		subIdx := uint8(i)
		if k == 1 {
			subIdx = page.ValuePtrSubIndex(ptr)
		}
		it.ptrMap[recordKey{
			fileID: ptr.FileID,
			offset: ptr.Offset,
			subIdx: subIdx,
		}] = recordLoc{
			fileID: dst.FileID,
			offset: dst.Offset,
			length: dst.Length,
		}
	}
	key := recordKey{
		fileID: ptr.FileID,
		offset: ptr.Offset,
		subIdx: page.ValuePtrSubIndex(ptr),
	}
	if mapped, ok := it.ptrMap[key]; ok {
		return page.ValuePtr{
			Offset: mapped.offset,
			FileID: mapped.fileID,
			Length: mapped.length,
		}, true, nil
	}
	return page.ValuePtr{}, false, fmt.Errorf(
		"vlog-rewrite: missing mapped target-policy subrecord file=%d offset=%d sub=%d",
		ptr.FileID,
		ptr.Offset,
		page.ValuePtrSubIndex(ptr),
	)
}

func (it *rewriteIterator) reencodeGroupedDictFrame(ptr page.ValuePtr, frameHeader valuelog.FrameHeader, rids []uint64) (page.ValuePtr, bool, error) {
	if it == nil || it.writer == nil || !it.baseDecision.Enabled || it.disableDict || it.readValue == nil {
		return page.ValuePtr{}, false, nil
	}
	if frameHeader.DictID == 0 || frameHeader.K == 0 {
		return page.ValuePtr{}, false, nil
	}
	k := int(frameHeader.K)
	if k <= 0 || k > valuelog.MaxFrameK || k > len(rids) || k > 255 {
		return page.ValuePtr{}, false, nil
	}
	dict, ok := it.dictBytesForID(frameHeader.DictID)
	if !ok || len(dict) == 0 {
		return page.ValuePtr{}, false, nil
	}

	for i := 0; i < k; i++ {
		src := page.ValuePtr{
			Offset: ptr.Offset,
			FileID: ptr.FileID,
			Length: page.ValuePtrMarkGrouped(0, uint8(i)),
		}
		value, err := it.readValue(src)
		if err != nil {
			if errors.Is(err, valuelog.ErrMissingDict) {
				return page.ValuePtr{}, false, nil
			}
			return page.ValuePtr{}, false, err
		}
		dst, err := it.writer.appendValueWithDict(frameHeader.DictID, dict, rids[i], value)
		if err != nil {
			if errors.Is(err, valuelog.ErrMissingDict) {
				return page.ValuePtr{}, false, nil
			}
			return page.ValuePtr{}, false, err
		}
		it.ptrMap[recordKey{
			fileID: ptr.FileID,
			offset: ptr.Offset,
			subIdx: uint8(i),
		}] = recordLoc{
			fileID: dst.FileID,
			offset: dst.Offset,
			length: dst.Length,
		}
	}
	key := recordKey{
		fileID: ptr.FileID,
		offset: ptr.Offset,
		subIdx: page.ValuePtrSubIndex(ptr),
	}
	if mapped, ok := it.ptrMap[key]; ok {
		return page.ValuePtr{
			Offset: mapped.offset,
			FileID: mapped.fileID,
			Length: mapped.length,
		}, true, nil
	}
	return page.ValuePtr{}, false, fmt.Errorf(
		"vlog-rewrite: missing mapped grouped dict subrecord file=%d offset=%d sub=%d",
		ptr.FileID,
		ptr.Offset,
		page.ValuePtrSubIndex(ptr),
	)
}

func (it *rewriteIterator) reencodeGroupedBlockFrameWithDict(ptr page.ValuePtr, frameHeader valuelog.FrameHeader, rids []uint64, offsets []uint32) (page.ValuePtr, bool, error) {
	if it == nil || it.writer == nil || !it.baseDecision.Enabled || it.disableDict || it.readValue == nil {
		return page.ValuePtr{}, false, nil
	}
	if frameHeader.DictID != 0 || frameHeader.K <= 1 {
		return page.ValuePtr{}, false, nil
	}
	k := int(frameHeader.K)
	if k <= 0 || k > valuelog.MaxFrameK || k > len(rids) || len(offsets) != k+1 || k > 255 {
		return page.ValuePtr{}, false, nil
	}
	dictID, err := it.preferredDictID(ptr.FileID)
	if err != nil {
		return page.ValuePtr{}, false, err
	}
	if dictID == 0 {
		return page.ValuePtr{}, false, nil
	}
	dict, ok := it.dictBytesForID(dictID)
	if !ok || len(dict) == 0 {
		return page.ValuePtr{}, false, nil
	}
	if !it.dictAdmittedForFile(ptr.FileID, dictID, dict) {
		return page.ValuePtr{}, false, nil
	}
	for i := 0; i < k; i++ {
		recordLen := int(offsets[i+1] - offsets[i])
		if recordLen >= rewriteDictMinPayloadBytes {
			continue
		}
		// Keep tiny payloads on block compression. Outer-leaf 4KiB pages are
		// handled below using decoded payload inspection.
		if recordLen < page.PageSize {
			return page.ValuePtr{}, false, nil
		}
	}

	for i := 0; i < k; i++ {
		src := page.ValuePtr{
			Offset: ptr.Offset,
			FileID: ptr.FileID,
			Length: page.ValuePtrMarkGrouped(0, uint8(i)),
		}
		value, err := it.readValue(src)
		if err != nil {
			if errors.Is(err, valuelog.ErrMissingDict) {
				return page.ValuePtr{}, false, nil
			}
			return page.ValuePtr{}, false, err
		}
		if len(value) < rewriteDictMinPayloadBytes && !rewriteAllowDictForSmallPayload(value) {
			return page.ValuePtr{}, false, nil
		}
		dst, err := it.writer.appendValueWithDict(dictID, dict, rids[i], value)
		if err != nil {
			if errors.Is(err, valuelog.ErrMissingDict) {
				return page.ValuePtr{}, false, nil
			}
			return page.ValuePtr{}, false, err
		}
		it.ptrMap[recordKey{
			fileID: ptr.FileID,
			offset: ptr.Offset,
			subIdx: uint8(i),
		}] = recordLoc{
			fileID: dst.FileID,
			offset: dst.Offset,
			length: dst.Length,
		}
	}
	key := recordKey{
		fileID: ptr.FileID,
		offset: ptr.Offset,
		subIdx: page.ValuePtrSubIndex(ptr),
	}
	if mapped, ok := it.ptrMap[key]; ok {
		return page.ValuePtr{
			Offset: mapped.offset,
			FileID: mapped.fileID,
			Length: mapped.length,
		}, true, nil
	}
	return page.ValuePtr{}, false, fmt.Errorf(
		"vlog-rewrite: missing mapped grouped block subrecord file=%d offset=%d sub=%d",
		ptr.FileID,
		ptr.Offset,
		page.ValuePtrSubIndex(ptr),
	)
}

func (it *rewriteIterator) reencodeSingleRecord(ptr page.ValuePtr, frameHeader valuelog.FrameHeader, rids []uint64, offsets []uint32, payload []byte) (page.ValuePtr, bool, error) {
	if it == nil || it.writer == nil || !it.baseDecision.Enabled {
		return page.ValuePtr{}, false, nil
	}
	if frameHeader.K != 1 {
		return page.ValuePtr{}, false, nil
	}
	if len(rids) != 1 || len(offsets) != 2 {
		return page.ValuePtr{}, false, nil
	}
	start, end := offsets[0], offsets[1]
	if start > end {
		return page.ValuePtr{}, false, nil
	}
	emitRaw, err := it.configureWriterForSegment(ptr.FileID)
	if err != nil {
		return page.ValuePtr{}, false, err
	}

	// Single uncompressed records: skip re-encoding when the segment is
	// empirically incompressible; otherwise re-encode with the resolved codec.
	if frameHeader.Flags&valuelog.FrameFlagCompressed == 0 {
		if emitRaw {
			return page.ValuePtr{}, false, nil
		}
		if end > uint32(len(payload)) {
			return page.ValuePtr{}, false, nil
		}
		newPtr, err := it.writer.appendValue(rids[0], payload[start:end])
		if err != nil {
			return page.ValuePtr{}, false, err
		}
		return newPtr, true, nil
	}

	if frameHeader.DictID != 0 || it.readValue == nil {
		return page.ValuePtr{}, false, nil
	}
	value, err := it.readValue(ptr)
	if err != nil {
		if errors.Is(err, valuelog.ErrMissingDict) {
			return page.ValuePtr{}, false, nil
		}
		return page.ValuePtr{}, false, err
	}
	if emitRaw {
		newPtr, err := it.writer.appendRawUnencodedValue(rids[0], value)
		if err != nil {
			return page.ValuePtr{}, false, err
		}
		return newPtr, true, nil
	}

	// For large single-record block frames, reuse the segment's observed dict
	// (when holdout-verified) to increase post-rewrite dict coverage.
	if !it.disableDict && int(end-start) >= page.PageSize {
		dictID, err := it.preferredDictID(ptr.FileID)
		if err != nil {
			return page.ValuePtr{}, false, err
		}
		if dictID != 0 {
			if dict, ok := it.dictBytesForID(dictID); ok && len(dict) > 0 &&
				(len(value) >= rewriteDictMinPayloadBytes || rewriteAllowDictForSmallPayload(value)) &&
				it.dictAdmittedForFile(ptr.FileID, dictID, dict) {
				newPtr, err := it.writer.appendValueWithDict(dictID, dict, rids[0], value)
				if err != nil {
					if errors.Is(err, valuelog.ErrMissingDict) {
						return page.ValuePtr{}, false, nil
					}
					return page.ValuePtr{}, false, err
				}
				return newPtr, true, nil
			}
		}
	}

	// Single-record block frames were often produced by the live write path when
	// values arrived one at a time. Rewrite can see neighboring live records, so
	// decode and regroup them instead of preserving weak k=1 frames.
	newPtr, err := it.writer.appendValue(rids[0], value)
	if err != nil {
		return page.ValuePtr{}, false, err
	}
	return newPtr, true, nil
}

func (it *rewriteIterator) notePreferredDictID(fileID uint32, dictID uint64) {
	if it == nil || dictID == 0 {
		return
	}
	if it.preferredDictByFile == nil {
		it.preferredDictByFile = make(map[uint32]uint64)
	}
	if _, exists := it.preferredDictByFile[fileID]; !exists {
		it.preferredDictByFile[fileID] = dictID
	}
	if it.preferredDictGlobal == 0 {
		it.preferredDictGlobal = dictID
	}
}

func (it *rewriteIterator) preferredDictID(fileID uint32) (uint64, error) {
	if it == nil {
		return 0, nil
	}
	if it.preferredDictByFile != nil {
		if dictID, ok := it.preferredDictByFile[fileID]; ok {
			if dictID != 0 {
				return dictID, nil
			}
			return it.preferredDictGlobal, nil
		}
	}
	if it.vlogs != nil && it.vlogs.Files != nil {
		if seg := it.vlogs.Files[fileID]; seg != nil {
			dictID, err := scanValueLogSegmentPreferredDictID(seg)
			if err != nil {
				return 0, err
			}
			if dictID != 0 {
				// Only pin the segment-local preference when the dict bytes are
				// actually resolvable. Segments can contain stale dict IDs.
				if _, ok := it.dictBytesForID(dictID); !ok {
					dictID = 0
				}
			}
			if it.preferredDictByFile == nil {
				it.preferredDictByFile = make(map[uint32]uint64)
			}
			// Cache the scan outcome (including dictID=0) so each segment is
			// scanned at most once during a rewrite run.
			it.preferredDictByFile[fileID] = dictID
			if dictID != 0 {
				if it.preferredDictGlobal == 0 {
					it.preferredDictGlobal = dictID
				}
				return dictID, nil
			}
		}
	}
	return it.preferredDictGlobal, nil
}

func (it *rewriteIterator) dictBytesForID(dictID uint64) ([]byte, bool) {
	if it == nil || dictID == 0 || it.dictLookup == nil {
		return nil, false
	}
	if it.dictCache == nil {
		it.dictCache = make(map[uint64]rewriteDictCacheEntry)
	}
	if cached, ok := it.dictCache[dictID]; ok {
		return cached.bytes, cached.ok
	}
	dict, err := it.dictLookup(dictID)
	if err != nil || len(dict) == 0 {
		it.dictCache[dictID] = rewriteDictCacheEntry{ok: false}
		return nil, false
	}
	dictCopy := append([]byte(nil), dict...)
	it.dictCache[dictID] = rewriteDictCacheEntry{bytes: dictCopy, ok: true}
	return dictCopy, true
}

func (it *rewriteIterator) Valid() bool {
	it.ensure()
	return it.err == nil && it.inner.Valid()
}

func (it *rewriteIterator) Next() {
	it.cached = false
	it.inner.Next()
}

func (it *rewriteIterator) Seek(key []byte) {
	it.cached = false
	it.inner.Seek(key)
}

func (it *rewriteIterator) UnsafeKey() []byte {
	return it.inner.UnsafeKey()
}

func (it *rewriteIterator) UnsafeValue() []byte {
	it.ensure()
	return it.val
}

func (it *rewriteIterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *rewriteIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *rewriteIterator) KeyCopy(dst []byte) []byte {
	k := it.UnsafeKey()
	if k == nil {
		return nil
	}
	return append(dst[:0], k...)
}

func (it *rewriteIterator) ValueCopy(dst []byte) []byte {
	v := it.UnsafeValue()
	if v == nil {
		return nil
	}
	return append(dst[:0], v...)
}

func (it *rewriteIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	it.ensure()
	return it.val, it.ptr, it.flags
}

func (it *rewriteIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	it.ensure()
	return it.val, it.ptr, it.flags, it.revision
}

func (it *rewriteIterator) Error() error {
	if it.err != nil {
		return it.err
	}
	return it.inner.Error()
}

func (it *rewriteIterator) IsDeleted() bool {
	return false
}

func (it *rewriteIterator) Close() error {
	return it.inner.Close()
}

func (it *rewriteIterator) Domain() (start, end []byte) {
	return it.inner.Domain()
}

func readRawRecord(r io.ReaderAt, ptr page.ValuePtr) ([]byte, error) {
	if ptr.Offset < 4 {
		return nil, fmt.Errorf("vlog-rewrite: invalid pointer offset %d", ptr.Offset)
	}
	start := int64(ptr.Offset - 4)
	recordLen := page.ValuePtrRecordLength(ptr)
	if valueLogRecordLengthNeedsHeader(ptr, recordLen) {
		var err error
		recordLen, err = readValueLogRecordLengthFromHeader(r, start)
		if err != nil {
			return nil, err
		}
	}
	size := int64(recordLen) + 4
	if size < int64(valuelog.HeaderSize) {
		return nil, valuelog.ErrCorrupt
	}
	if size > int64(int(^uint(0)>>1)) {
		return nil, fmt.Errorf("vlog-rewrite: record too large")
	}
	buf := make([]byte, size)
	if _, err := r.ReadAt(buf, start); err != nil {
		return nil, err
	}
	return buf, nil
}

func rewriteReservedLanes(mgr *valuelog.Manager, reserveLeaf bool) []uint32 {
	var reserved []uint32
	if mgr != nil {
		reserved = mgr.ReservedRewriteLanes()
	}
	if reserveLeaf {
		reserved = append(reserved, rewriteLeafLogLaneID)
	}
	return reserved
}

func newRewriteLaneOverflowFunc(dir string, mgr *valuelog.Manager, reserveLeaf bool) func(exhausted map[uint32]struct{}) (uint32, uint32, bool, error) {
	return func(exhausted map[uint32]struct{}) (uint32, uint32, bool, error) {
		segs, scanErr := rewriteWALSegmentsLister(dir)
		if scanErr != nil {
			return 0, 0, false, scanErr
		}
		reserved := rewriteReservedLanes(mgr, reserveLeaf)
		for l := range exhausted {
			reserved = append(reserved, l)
		}
		nextLane, nextStartSeq := chooseRewriteLane(segs, reserved...)
		if _, skip := exhausted[nextLane]; skip {
			return 0, 0, false, nil
		}
		for _, r := range reserved {
			if r == nextLane {
				return 0, 0, false, nil
			}
		}
		if mgr != nil {
			if remoteMax := mgr.RemoteMaxSeqByLane(); len(remoteMax) > 0 {
				if rSeq := remoteMax[nextLane]; rSeq > nextStartSeq {
					nextStartSeq = rSeq
				}
			}
		}
		return nextLane, nextStartSeq, true, nil
	}
}

func chooseRewriteLane(segments []logSegment, reserved ...uint32) (uint32, uint32) {
	maxSeq := make(map[uint32]uint32)
	reservedSet := make(map[uint32]struct{}, len(reserved)+2)
	// The outer-leaf lane is a format-level namespace reservation even when the
	// current DB has outer-leaf logging disabled. Reusing it for ordinary values
	// makes a ValuePtr's physical namespace ambiguous during bounded recovery.
	reservedSet[rewriteLeafLogLaneID] = struct{}{}
	// The system value-log lane (254) stores raw dictID=0/templateID=0 records
	// only and is skipped by SystemMetadataGC and RID-watermark caching.
	reservedSet[SystemValueLogLaneID] = struct{}{}
	for _, lane := range reserved {
		reservedSet[lane] = struct{}{}
	}
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		lane, _ := valuelog.DecodeFileID(seg.fileID)
		if seg.seq > uint64(^uint32(0)) {
			maxSeq[lane] = ^uint32(0)
			continue
		}
		if uint32(seg.seq) > maxSeq[lane] {
			maxSeq[lane] = uint32(seg.seq)
		}
	}
	const maxRewriteSegSeq = (1 << 23) - 1
	for lane := uint32(255); lane > 0; lane-- {
		if _, skip := reservedSet[lane]; skip {
			continue
		}
		if maxSeq[lane] < maxRewriteSegSeq {
			return lane, maxSeq[lane]
		}
	}
	return 0, maxSeq[0]
}

func maxRewriteLaneSeq(segments []logSegment, want uint32) uint32 {
	var maxSeq uint32
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		lane, _ := valuelog.DecodeFileID(seg.fileID)
		if lane != want {
			continue
		}
		if uint32(seg.seq) > maxSeq {
			maxSeq = uint32(seg.seq)
		}
	}
	return maxSeq
}

func maxRewriteLaneSeqFromSet(set *valuelog.Set, want uint32) uint32 {
	if set == nil || len(set.Files) == 0 {
		return 0
	}
	var maxSeq uint32
	for id := range set.Files {
		lane, seq := valuelog.DecodeFileID(id)
		if lane != want {
			continue
		}
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq
}

func valueLogSegmentStats(dir string) (count int, bytes int64, err error) {
	segments, err := listValueLogSegments(dir)
	if err != nil {
		return 0, 0, err
	}
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		if seg.size > 0 {
			count++
			bytes += seg.size
			continue
		}
		if seg.size == 0 {
			// Keep zero-length segments visible in stats (rare but possible for
			// newly-created/truncated files).
			if _, statErr := os.Stat(seg.path); statErr == nil {
				count++
			}
			continue
		}
		info, statErr := os.Stat(seg.path)
		if statErr == nil {
			count++
			bytes += info.Size()
		}
	}
	return count, bytes, nil
}

func (db *DB) valueLogSegmentStatsValueOnly(dir string) (count int, bytes int64, err error) {
	segments, err := listValueLogSegments(dir)
	if err != nil {
		return 0, 0, err
	}
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		if db != nil && db.isLeafLogValueFile(uint32(seg.fileID), &valuelog.File{Path: seg.path}) {
			continue
		}
		if seg.size > 0 {
			count++
			bytes += seg.size
			continue
		}
		if seg.size == 0 {
			if _, statErr := os.Stat(seg.path); statErr == nil {
				count++
			}
			continue
		}
		info, statErr := os.Stat(seg.path)
		if statErr == nil {
			count++
			bytes += info.Size()
		}
	}
	return count, bytes, nil
}

func valueLogSegmentStatsFromFiles(files map[uint32]*valuelog.File) (count int, bytes int64) {
	if len(files) == 0 {
		return 0, 0
	}
	for _, f := range files {
		if f == nil {
			continue
		}
		count++
		bytes += fileSize(f)
	}
	return count, bytes
}

func removeOldValueLogSegments(segments []logSegment) error {
	for _, seg := range segments {
		if !seg.valueLog {
			continue
		}
		if err := removePersistentFileBestEffort(filepath.Dir(seg.path), seg.path, valueLogResourceForPath(seg.path)); err != nil {
			return err
		}
	}
	return nil
}

func joinNonNilErrors(a, b error) error {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return errors.Join(a, b)
}

// Reuse an original physical-cleanup receipt so its containing payload and
// sibling errors remain reachable through ordinary caller wrapping.
func joinOriginalWriterCleanup(prior, actual error) error {
	if actual == nil {
		return prior
	}
	if prior == nil {
		return actual
	}
	if original, ok := actual.(interface{ LinkPriorCleanupError(error) }); ok {
		original.LinkPriorCleanupError(prior)
		return actual
	}
	if original, ok := prior.(interface{ LinkPriorCleanupError(error) }); ok {
		original.LinkPriorCleanupError(actual)
		return prior
	}
	return errors.Join(prior, actual)
}
