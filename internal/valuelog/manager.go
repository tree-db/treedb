package valuelog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/limits"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
	templ "treedb.dev/internal/template"
)

const (
	// Keep decoded grouped-frame retention bounded while allowing enough entries
	// to cover hot read working sets (including K=32 128 KiB packed leaf frames).
	// Shards are lazily allocated per populated file, and bytes are capped by the
	// manager-level budget below.
	defaultGroupedFrameCacheEntries     = 4096
	defaultGroupedFrameCacheMaxRawBytes = 1 << 20
	defaultGroupedFrameCacheMaxBytes    = 64 << 20
	valueLogRecordCRCPrefixBytes        = HeaderSize - headerWithoutCRC

	// Per-segment cooldown after sealed lazy-mmap eviction prevents scans
	// exceeding the cap from immediately re-admitting an evicted segment and
	// issuing full-segment MADV_DONTNEED syscalls on every read. Repeated
	// evictions shortly after re-admission double the cooldown up to the max.
	defaultSealedMmapEvictCooldown    = 1 * time.Second
	defaultSealedMmapEvictMaxCooldown = 30 * time.Second

	// Per-class (value vs leaf) token-bucket pacing caps sustained eviction
	// rate during cold scans across many segments while allowing short warm-up
	// bursts immediately.
	defaultSealedMmapEvictBurst        = 32.0
	defaultSealedMmapEvictRefillPerSec = 2.0
	// Pending paced-admission reservations expire if the target is not retried.
	defaultSealedMmapReserveTTL = 5 * time.Second
	// Bound retained cooldown/pacing map entries to prevent unbounded growth
	// across large segment inventories during cold scans.
	defaultSealedMmapMaxCooldownEntries = 4096
)

type sealedMmapOverflowDeadline struct {
	retryAfter        time.Time
	retryEpoch        uint64
	countCap          int64
	bytesCap          int64
	reserveRetryAfter time.Time
	reserveOwner      *File
	reserveEpoch      uint64
	reserveCountCap   int64
	reserveBytesCap   int64
}

type sealedMmapPendingReserve struct {
	target    *File
	targetID  uint32
	bytes     uint64
	slots     int
	expiresAt time.Time
	countCap  int64
	bytesCap  int64
}

type sealedMmapResidencyEntry struct {
	file  *File
	bytes uint64
}

type sealedMmapResidencyClass struct {
	entries map[uint32]sealedMmapResidencyEntry
	bytes   uint64
}

type sealedMmapEvictCooldownEntry struct {
	file         *File
	blockedUntil time.Time
	retryAfter   time.Time
	retryEpoch   uint64
	cooldown     time.Duration
	lastAdmit    time.Time
	countCap     int64
	bytesCap     int64
}

type sealedMmapEvictRateBucket struct {
	initialized bool
	tokens      float64
	lastRefill  time.Time
}

func (b *sealedMmapEvictRateBucket) refill(now time.Time) {
	if !b.initialized {
		b.initialized = true
		b.tokens = defaultSealedMmapEvictBurst
		b.lastRefill = now
		return
	}
	if !now.After(b.lastRefill) {
		return
	}
	elapsed := now.Sub(b.lastRefill).Seconds()
	b.lastRefill = now
	b.tokens += elapsed * defaultSealedMmapEvictRefillPerSec
	if b.tokens > defaultSealedMmapEvictBurst {
		b.tokens = defaultSealedMmapEvictBurst
	}
}

func (b *sealedMmapEvictRateBucket) canConsume(now time.Time, n float64) bool {
	if n <= 0 {
		return true
	}
	if n > defaultSealedMmapEvictBurst {
		return false
	}
	b.refill(now)
	return b.tokens >= n
}

func (b *sealedMmapEvictRateBucket) deficitWait(now time.Time, n float64) time.Duration {
	b.refill(now)
	deficit := n - b.tokens
	if deficit <= 0 {
		return 0
	}
	wait := time.Duration(math.Ceil((deficit / defaultSealedMmapEvictRefillPerSec) * float64(time.Second)))
	const minWait = 10 * time.Millisecond
	if wait < minWait {
		return minWait
	}
	if wait > defaultSealedMmapEvictMaxCooldown {
		return defaultSealedMmapEvictMaxCooldown
	}
	return wait
}

func (b *sealedMmapEvictRateBucket) consume(now time.Time, n float64) {
	if n <= 0 {
		return
	}
	b.refill(now)
	b.tokens -= n
	if b.tokens < 0 {
		b.tokens = 0
	}
}

type sealedLazyMmapDenyReason uint8

const (
	sealedLazyMmapDenyNone sealedLazyMmapDenyReason = iota
	sealedLazyMmapDenyCountCap
	sealedLazyMmapDenyBytesCap
)

// File represents a value-log segment on disk.
type File struct {
	ID uint32
	// reopenedColdPrefixLo packs into the 4-byte alignment hole after ID
	// (before Path string, 8-byte aligned) so File keeps its exact 3128B layout.
	// Together with reopenedColdPrefixHi (48-bit exact byte watermark), it
	// records the pre-existing cold on-disk prefix of a reopened >=1 MiB
	// non-leaf value segment so cold pre-existing offsets use pread64 while
	// newly appended offsets honor CurrentWritableMmap.
	reopenedColdPrefixLo uint32
	Path                 string
	File                 *os.File
	sharedFile           *stableio.SharedReadFile
	remote               *remoteSegmentSource
	manager              *Manager
	RefCount             atomic.Int64
	IsZombie             atomic.Bool
	retryDeletePending   atomic.Bool
	stableIdentity       rootpublication.StableIdentity
	stableNamespace      string
	stableObserved       bool
	// pendingRetiredReconcile packs into the alignment hole after
	// stableObserved so File keeps its exact layout.
	pendingRetiredReconcile atomic.Bool
	// Registered parent authority is immutable and independent of pin observation.
	// Registration closes its short-lived handle; retirement retains its own.
	registeredParentIdentity rootpublication.StableIdentity
	// retirementIdentity is captured under manager.mu before retirement or
	// destructive admission. It survives Close and is independent of pins.
	retirementIdentity rootpublication.StableIdentity
	// deletionAdmissions is protected by manager.mu. Eviction must retain the
	// exact owner and parent until each admitted destructive attempt finishes.
	deletionAdmissions int
	// deletionDone is lazily allocated under manager.mu when a caller awaits
	// an in-flight deletion admission and closed when deletionAdmissions hits 0.
	deletionDone chan struct{}
	// The physical parent is captured with retirementIdentity, independently of
	// an optional pin registry. A missing configured alias is not absence proof.
	retirementParentMu       sync.Mutex
	retirementParent         *retirementParentHandle
	retirementParentIdentity rootpublication.StableIdentity
	retirementParentReleased bool
	currentWritable          atomic.Bool
	dictLookup               DictLookup
	templateLookup           TemplateLookup
	templateDecodeOpts       templ.DecodeOptions
	templateDefCache         *templateDefCache
	cipher                   *crypto.FrameCipher
	// compactLeafPayloadAllowed is derived at open time from the file ID and
	// path. Hot reads should not re-run filepath parsing for every leaf payload.
	// Tests may still construct File literals directly; those fall back to
	// deriving eligibility from ID/Path in allowsCompactLeafPayload.
	compactLeafPayloadAllowed    bool
	compactLeafPayloadAllowedSet bool

	cacheMu    sync.RWMutex
	groupedMu  sync.Mutex
	scratchMu  sync.Mutex
	cacheStart atomic.Int64
	cacheK     int
	cacheFlags byte
	// cacheRawPooled tracks whether cacheRaw currently owns a pooled decode
	// scratch buffer that must be returned on eviction. Packed into the
	// alignment hole after cacheFlags so leafFrameIndex adds 0 bytes to File.
	cacheRawPooled bool
	cacheLen       int
	cacheOffs      [MaxFrameK + 1]uint32
	cacheRaw       []byte
	// decodeScratch retains reusable decode buffers for compressed grouped reads,
	// reducing sync.Pool churn across adjacent and parallel frame misses.
	decodeScratch      []byte
	decodeScratchSpare [][]byte
	leafFrameIndex     atomic.Pointer[LeafFrameIndex]

	groupedFrameCacheEntries  int
	groupedFrameCacheMaxRaw   int
	groupedFrameCacheMaxBytes int64
	groupedFrameCacheBudget   *groupedFrameCacheBudget
	groupedFrameCache         atomic.Pointer[groupedFrameCache]

	closed atomic.Bool
	// Close completion and physical deletion are cold-path operations.
	closeMu                     sync.Mutex
	closeErr                    error
	closeReceipt                FileCleanupFailure
	terminalParent              *os.File
	constructionParents         [2]*os.File
	constructionParentAttempted [2]bool
	terminalParentAttempted     bool
	constructionParentErrors    [2]error
	terminalParentErr           error
	producerMetadata            *retainedalloc.Owner
	producerCharge              uint64
	terminalNext                *File
	terminalMu                  sync.Mutex
	terminalAttempted           bool
	terminalErr                 error
	failureNext                 *File
	failureRegistered           bool
	closeAttempted              bool
	terminalWalk                atomic.Bool
	producerDetached            atomic.Bool
	// sealedPromotionState packs into the 4-byte alignment hole before
	// producerDeleteGuards (8-byte aligned) so File keeps its exact 3128B size.
	sealedPromotionState atomic.Uint32
	producerDeleteGuards atomic.Int64
	deleteMu             sync.Mutex
	deleteCompleted      bool // protected by deleteMu; never recheck a retired inode
	// legacyMappingV6 packs into the 7-byte alignment hole after deleteCompleted
	// so sealedRewriteDecision (8B, 8B-aligned) adds 0 bytes to File (3128B).
	legacyMappingV6 bool
	// reopenedColdPrefixHi packs into the 2-byte alignment hole after
	// legacyMappingV6 (before readCacheState, 4-byte aligned) so File keeps
	// its exact 3128B layout. Set once at openFile for pre-existing >=1 MiB
	// non-leaf value segments alongside reopenedColdPrefixLo.
	reopenedColdPrefixHi uint16
	// readCacheState packs into the remaining 4B-aligned slot of the same
	// alignment hole so File keeps its exact 3128B layout.
	readCacheState atomic.Uint32

	// mmapData holds the current read-only mapping. Readers load it without locks.
	mmapData         atomic.Value // stores []byte (may be nil slice)
	fileSize         atomic.Int64 // last known on-disk size; 0 means unknown
	verifiedFileSize atomic.Int64 // size observed from stat/barrier; 0 means unknown

	remapMu        sync.Mutex
	remapRequested atomic.Bool
	// Queued/running asynchronous remap borrows this original containing File.
	// closeMu serializes admission with Close; Close joins outside all locks.
	remapWorkers sync.WaitGroup

	currentMappingV6       ownedMmapV6
	sealedRewriteDecision  atomic.Uint64
	deadMappings           []ownedMmapV6
	deadMappedBytes        atomic.Uint64
	remapCount             atomic.Uint64
	deadMappingsCount      atomic.Uint64
	sealedMapDeniedByCount atomic.Uint64
	sealedMapDeniedByBytes atomic.Uint64
	sealedLazyMmapDenied   atomic.Bool
	// sealedCodecFlags packs into the 4-byte alignment hole after
	// sealedLazyMmapDenied before sealedLazyMmapDeniedCountCap (8-byte aligned)
	// so File does not grow.
	sealedCodecFlags atomic.Uint32
	// Deny-budget snapshot used to preserve cheap deny fast-paths while still
	// allowing recovery when global sealed mmap budgets are raised.
	sealedLazyMmapDeniedCountCap atomic.Int64
	sealedLazyMmapDeniedBytesCap atomic.Int64
	mmapReadHits                 atomic.Uint64
	mmapReadHitShards            [16]mmapReadHitShard
	mmapReadMissNoMapping        atomic.Uint64
	// mmapReadMissOutOfRange counts reads that miss because the requested record
	// range is not currently covered by the active mmap.
	mmapReadMissOutOfRange atomic.Uint64
	// mmapReadMissDeadMappingCap counts fallback reads where remap growth is
	// skipped because the dead-mapping budget is exhausted.
	mmapReadMissDeadMappingCap atomic.Uint64
	// mmapReadFallbackReadAt counts reads that ultimately fall back to ReadAt.
	mmapReadFallbackReadAt atomic.Uint64
	// readRecordCRCChecks counts value-log record checksum computations on read paths.
	readRecordCRCChecks atomic.Uint64
}

// IsCurrentWritable reports whether this segment may still receive appends.
// RegisteredParentIdentity is the immutable physical parent captured by the
// original checked file registration, not a newly opened namespace authority.
func (f *File) RegisteredParentIdentity() rootpublication.StableIdentity {
	if f == nil {
		return rootpublication.StableIdentity{}
	}
	return f.registeredParentIdentity
}

func (f *File) IsCurrentWritable() bool {
	return f != nil && !f.IsZombie.Load() && f.currentWritable.Load()
}

// LeafFrameIndex returns the cached per-segment leaf frame directory bound to f.
func (f *File) LeafFrameIndex() *LeafFrameIndex {
	if f == nil {
		return nil
	}
	return f.leafFrameIndex.Load()
}

// SetSealedLeafFrameIndex installs an immutable leaf frame directory on f.
func (f *File) SetSealedLeafFrameIndex(idx *LeafFrameIndex) {
	if f == nil {
		return
	}
	if idx == nil {
		f.leafFrameIndex.Store(nil)
		return
	}
	sealed := idx.Seal()
	f.leafFrameIndex.Store(sealed)
	if sealed.FastBlockCodecKnown() {
		if epoch, cacheable := f.SealedCodecEpoch(); cacheable {
			f.SetCachedSealedHasFastBlockCodecIfEpoch(epoch, sealed.HasFastBlockCodec())
		}
	}
}

// NoteAppendedLeafFrame records an appended leaf frame or record onto f's live
// per-segment leaf frame directory.
func (f *File) NoteAppendedLeafFrame(offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool) {
	if f == nil || expectedLen == 0 {
		return
	}
	f.ensureMutableLeafFrameIndex().NoteAppendedLeafFrame(offset, expectedLen, k8, fastBlockCodec)
}

const (
	sealedCodecFlagMinLZChecked uint32 = 1 << iota
	sealedCodecFlagHasMinLZ
	sealedCodecFlagFastBlockChecked
	sealedCodecFlagHasFastBlock

	sealedCodecEpochShift uint32 = 4
)

// SealedPromotionVerdict caches the outcome of a bounded segment promotion
// probe for a sealed value-log segment. Zero means uncached/unknown.
type SealedPromotionVerdict uint8

const (
	SealedPromotionUnknown SealedPromotionVerdict = iota
	SealedPromotionUpgrade
	SealedPromotionKeepCurrent
	SealedPromotionKeepMinLZ
	SealedPromotionEmitRaw
	// SealedPromotionNoSamples caches a complete scan that found zero probeable
	// plain block frames (e.g. encrypted-only or >4 MiB-only segments) so
	// repeated plans skip disk re-scans while preserving probed=false.
	SealedPromotionNoSamples
)

const (
	sealedPromotionVerdictMask uint32 = 0x7
	sealedPromotionKeyShift    uint32 = 3
	sealedPromotionKeyMask     uint32 = 0x1FFF
	sealedPromotionEpochShift  uint32 = 16
	sealedPromotionEpochMask   uint32 = 0xFFFF
)

func (f *File) bumpSealedCodecEpoch() {
	if f == nil {
		return
	}
	for {
		old := f.sealedCodecFlags.Load()
		next := ((old >> sealedCodecEpochShift) + 1) << sealedCodecEpochShift
		if f.sealedCodecFlags.CompareAndSwap(old, next) {
			f.sealedPromotionState.Store(0)
			f.sealedRewriteDecision.Store(0)
			return
		}
	}
}

// SealedCodecEpoch returns the current sealed codec-cache epoch when the
// segment is sealed (not currentWritable). Active writable segments return
// (0, false) so callers must not latch scan results captured while writable.
func (f *File) SealedCodecEpoch() (epoch uint32, sealed bool) {
	if f == nil || f.currentWritable.Load() {
		return 0, false
	}
	flags := f.sealedCodecFlags.Load()
	if f.currentWritable.Load() {
		return 0, false
	}
	return flags >> sealedCodecEpochShift, true
}

// CachedSealedHasMinLZ returns the cached MinLZ frame-presence result for a
// sealed segment. Active writable or uncached segments return (false, false).
func (f *File) CachedSealedHasMinLZ() (has bool, known bool) {
	if f == nil || f.currentWritable.Load() {
		return false, false
	}
	flags := f.sealedCodecFlags.Load()
	if f.currentWritable.Load() || flags&sealedCodecFlagMinLZChecked == 0 {
		return false, false
	}
	return flags&sealedCodecFlagHasMinLZ != 0, true
}

// SetCachedSealedHasMinLZ latches the MinLZ frame-presence scan result for a
// sealed segment. Active writable segments are never latched because new frames
// may still be appended.
func (f *File) SetCachedSealedHasMinLZ(has bool) {
	if epoch, ok := f.SealedCodecEpoch(); ok {
		f.SetCachedSealedHasMinLZIfEpoch(epoch, has)
	}
}

// SetCachedSealedHasMinLZIfEpoch latches the MinLZ frame-presence scan result
// only if the segment is still sealed at the exact epoch captured before the
// scan started, preventing stale negatives across promote/demote transitions.
func (f *File) SetCachedSealedHasMinLZIfEpoch(epoch uint32, has bool) bool {
	if f == nil || f.currentWritable.Load() {
		return false
	}
	for {
		old := f.sealedCodecFlags.Load()
		if f.currentWritable.Load() || (old>>sealedCodecEpochShift) != epoch {
			return false
		}
		next := (old &^ sealedCodecFlagHasMinLZ) | sealedCodecFlagMinLZChecked
		if has {
			next |= sealedCodecFlagHasMinLZ
		}
		if f.sealedCodecFlags.CompareAndSwap(old, next) {
			return true
		}
	}
}

// CachedSealedHasFastBlockCodec returns the cached fast-block-codec (LZ4 or
// MinLZ) frame-presence result for a sealed segment. Active writable or
// uncached segments return (false, false).
func (f *File) CachedSealedHasFastBlockCodec() (has bool, known bool) {
	if f == nil || f.currentWritable.Load() {
		return false, false
	}
	flags := f.sealedCodecFlags.Load()
	if f.currentWritable.Load() || flags&sealedCodecFlagFastBlockChecked == 0 {
		return false, false
	}
	return flags&sealedCodecFlagHasFastBlock != 0, true
}

// SetCachedSealedHasFastBlockCodec latches the fast-block-codec (LZ4 or MinLZ)
// frame-presence scan result for a sealed segment. Active writable segments
// are never latched because new frames may still be appended.
func (f *File) SetCachedSealedHasFastBlockCodec(has bool) {
	if epoch, ok := f.SealedCodecEpoch(); ok {
		f.SetCachedSealedHasFastBlockCodecIfEpoch(epoch, has)
	}
}

// SetCachedSealedHasFastBlockCodecIfEpoch latches the fast-block-codec (LZ4 or
// MinLZ) frame-presence scan result only if the segment is still sealed at the
// exact epoch captured before the scan started, preventing stale negatives
// across promote/demote transitions.
func (f *File) SetCachedSealedHasFastBlockCodecIfEpoch(epoch uint32, has bool) bool {
	if f == nil || f.currentWritable.Load() {
		return false
	}
	for {
		old := f.sealedCodecFlags.Load()
		if f.currentWritable.Load() || (old>>sealedCodecEpochShift) != epoch {
			return false
		}
		next := (old &^ sealedCodecFlagHasFastBlock) | sealedCodecFlagFastBlockChecked
		if has {
			next |= sealedCodecFlagHasFastBlock
		}
		if f.sealedCodecFlags.CompareAndSwap(old, next) {
			return true
		}
	}
}

// CachedSealedPromotion returns the cached segment promotion verdict for a
// sealed segment matching policyKey (13-bit key). Active writable segments,
// uncached segments, or segments cached under a different policyKey return
// (SealedPromotionUnknown, false).
func (f *File) CachedSealedPromotion(policyKey uint16) (verdict SealedPromotionVerdict, known bool) {
	if f == nil || f.currentWritable.Load() {
		return SealedPromotionUnknown, false
	}
	epoch1 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() {
		return SealedPromotionUnknown, false
	}
	packed := f.sealedPromotionState.Load()
	if packed == 0 {
		return SealedPromotionUnknown, false
	}
	epoch2 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() || epoch1 != epoch2 {
		return SealedPromotionUnknown, false
	}
	if (packed >> sealedPromotionEpochShift) != (epoch1 & sealedPromotionEpochMask) {
		return SealedPromotionUnknown, false
	}
	if uint16((packed>>sealedPromotionKeyShift)&sealedPromotionKeyMask) != (policyKey & uint16(sealedPromotionKeyMask)) {
		return SealedPromotionUnknown, false
	}
	v := SealedPromotionVerdict(packed & sealedPromotionVerdictMask)
	if v == SealedPromotionUnknown || v > SealedPromotionNoSamples {
		return SealedPromotionUnknown, false
	}
	return v, true
}

// SetCachedSealedPromotion latches a promotion probe verdict for a sealed
// segment under policyKey (13-bit key). Active writable segments are never
// latched because new frames may still be appended.
func (f *File) SetCachedSealedPromotion(policyKey uint16, verdict SealedPromotionVerdict) bool {
	if epoch, ok := f.SealedCodecEpoch(); ok {
		return f.SetCachedSealedPromotionIfEpoch(epoch, policyKey, verdict)
	}
	return false
}

// SetCachedSealedPromotionIfEpoch latches a promotion probe verdict only if
// the segment is still sealed at the exact epoch captured before probing began,
// preventing stale verdicts across promote/demote transitions.
func (f *File) SetCachedSealedPromotionIfEpoch(epoch uint32, policyKey uint16, verdict SealedPromotionVerdict) bool {
	if f == nil || verdict == SealedPromotionUnknown || verdict > SealedPromotionNoSamples || f.currentWritable.Load() {
		return false
	}
	if (f.sealedCodecFlags.Load() >> sealedCodecEpochShift) != epoch {
		return false
	}
	packed := uint32(verdict&SealedPromotionVerdict(sealedPromotionVerdictMask)) |
		((uint32(policyKey) & sealedPromotionKeyMask) << sealedPromotionKeyShift) |
		((epoch & sealedPromotionEpochMask) << sealedPromotionEpochShift)
	f.sealedPromotionState.Store(packed)
	if f.currentWritable.Load() || (f.sealedCodecFlags.Load()>>sealedCodecEpochShift) != epoch {
		f.sealedPromotionState.CompareAndSwap(packed, 0)
		return false
	}
	return true
}

// SealedRewriteDecision caches the full policy-scoped outcome of a bounded
// multi-codec rewrite competition probe on an immutable value-log segment,
// including non-targetCodec winners (LZ4, ZSTDByteSplit4, Snappy, MinLZ, Raw)
// and non-default ZSTD levels, packed losslessly into 64 bits.
type SealedRewriteDecision struct {
	PolicyKey       uint32
	Probed          bool
	Action          uint8
	SkipReason      uint8
	ShouldRewrite   bool
	Incompressible  bool
	KeepSource      bool
	WinnerCodec     BlockCodec
	WinnerZSTDLevel uint8
	TargetZSTDLevel uint8
	CounterMode     uint8
	GeometryK       uint8
}

const (
	SealedRewritePolicyKeyMask uint32 = 0x1FFFFF

	sealedRewriteValidBit             uint64 = 1 << 0
	sealedRewriteEpochShift           uint64 = 1
	sealedRewriteEpochMask            uint64 = 0xFFFF
	sealedRewritePolicyKeyShift       uint64 = 17
	sealedRewritePolicyKeyMask64      uint64 = uint64(SealedRewritePolicyKeyMask)
	sealedRewriteProbedBit            uint64 = 1 << 38
	sealedRewriteActionShift          uint64 = 39
	sealedRewriteActionMask           uint64 = 0x3
	sealedRewriteSkipReasonShift      uint64 = 41
	sealedRewriteSkipReasonMask       uint64 = 0x7
	sealedRewriteShouldRewriteBit     uint64 = 1 << 44
	sealedRewriteIncompressibleBit    uint64 = 1 << 45
	sealedRewriteKeepSourceBit        uint64 = 1 << 46
	sealedRewriteWinnerCodecShift     uint64 = 47
	sealedRewriteWinnerCodecMask      uint64 = 0x7
	sealedRewriteWinnerZSTDLevelShift uint64 = 50
	sealedRewriteWinnerZSTDLevelMask  uint64 = 0x3
	sealedRewriteTargetZSTDLevelShift uint64 = 52
	sealedRewriteTargetZSTDLevelMask  uint64 = 0x3
	sealedRewriteCounterModeShift     uint64 = 54
	sealedRewriteCounterModeMask      uint64 = 0x3
	sealedRewriteGeometryKShift       uint64 = 56
	sealedRewriteGeometryKMask        uint64 = 0xFF
)

// PackSealedRewriteDecision packs (validBit, epoch16, SealedRewriteDecision)
// into a single 64-bit word. Returns (0, false) if any field exceeds its bit width.
func PackSealedRewriteDecision(epoch uint32, dec SealedRewriteDecision) (uint64, bool) {
	if dec.PolicyKey > SealedRewritePolicyKeyMask ||
		uint64(dec.Action) > sealedRewriteActionMask ||
		uint64(dec.SkipReason) > sealedRewriteSkipReasonMask ||
		uint64(dec.WinnerCodec) > sealedRewriteWinnerCodecMask ||
		uint64(dec.WinnerZSTDLevel) > sealedRewriteWinnerZSTDLevelMask ||
		uint64(dec.TargetZSTDLevel) > sealedRewriteTargetZSTDLevelMask ||
		uint64(dec.CounterMode) > sealedRewriteCounterModeMask {
		return 0, false
	}
	packed := sealedRewriteValidBit |
		((uint64(epoch) & sealedRewriteEpochMask) << sealedRewriteEpochShift) |
		((uint64(dec.PolicyKey) & sealedRewritePolicyKeyMask64) << sealedRewritePolicyKeyShift) |
		(uint64(dec.Action) << sealedRewriteActionShift) |
		(uint64(dec.SkipReason) << sealedRewriteSkipReasonShift) |
		(uint64(dec.WinnerCodec) << sealedRewriteWinnerCodecShift) |
		(uint64(dec.WinnerZSTDLevel) << sealedRewriteWinnerZSTDLevelShift) |
		(uint64(dec.TargetZSTDLevel) << sealedRewriteTargetZSTDLevelShift) |
		(uint64(dec.CounterMode) << sealedRewriteCounterModeShift) |
		(uint64(dec.GeometryK) << sealedRewriteGeometryKShift)
	if dec.Probed {
		packed |= sealedRewriteProbedBit
	}
	if dec.ShouldRewrite {
		packed |= sealedRewriteShouldRewriteBit
	}
	if dec.Incompressible {
		packed |= sealedRewriteIncompressibleBit
	}
	if dec.KeepSource {
		packed |= sealedRewriteKeepSourceBit
	}
	return packed, true
}

// UnpackSealedRewriteDecision decodes a 64-bit word produced by PackSealedRewriteDecision.
func UnpackSealedRewriteDecision(packed uint64) (epoch16 uint16, dec SealedRewriteDecision, ok bool) {
	if packed&sealedRewriteValidBit == 0 {
		return 0, SealedRewriteDecision{}, false
	}
	epoch16 = uint16((packed >> sealedRewriteEpochShift) & sealedRewriteEpochMask)
	dec = SealedRewriteDecision{
		PolicyKey:       uint32((packed >> sealedRewritePolicyKeyShift) & sealedRewritePolicyKeyMask64),
		Probed:          packed&sealedRewriteProbedBit != 0,
		Action:          uint8((packed >> sealedRewriteActionShift) & sealedRewriteActionMask),
		SkipReason:      uint8((packed >> sealedRewriteSkipReasonShift) & sealedRewriteSkipReasonMask),
		ShouldRewrite:   packed&sealedRewriteShouldRewriteBit != 0,
		Incompressible:  packed&sealedRewriteIncompressibleBit != 0,
		KeepSource:      packed&sealedRewriteKeepSourceBit != 0,
		WinnerCodec:     BlockCodec((packed >> sealedRewriteWinnerCodecShift) & sealedRewriteWinnerCodecMask),
		WinnerZSTDLevel: uint8((packed >> sealedRewriteWinnerZSTDLevelShift) & sealedRewriteWinnerZSTDLevelMask),
		TargetZSTDLevel: uint8((packed >> sealedRewriteTargetZSTDLevelShift) & sealedRewriteTargetZSTDLevelMask),
		CounterMode:     uint8((packed >> sealedRewriteCounterModeShift) & sealedRewriteCounterModeMask),
		GeometryK:       uint8((packed >> sealedRewriteGeometryKShift) & sealedRewriteGeometryKMask),
	}
	return epoch16, dec, true
}

// HasCachedSealedRewriteDecision reports whether f is currently sealed and
// holds a valid cached 64-bit rewrite competition decision at the current
// sealed codec epoch (under any policyKey).
func (f *File) HasCachedSealedRewriteDecision() bool {
	if f == nil || f.currentWritable.Load() || f.IsCurrentWritable() {
		return false
	}
	epoch1 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() {
		return false
	}
	packed := f.sealedRewriteDecision.Load()
	if packed == 0 {
		return false
	}
	epoch2 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() || epoch1 != epoch2 {
		return false
	}
	epoch16, _, ok := UnpackSealedRewriteDecision(packed)
	return ok && epoch16 == uint16(epoch1&uint32(sealedRewriteEpochMask))
}

// CachedSealedRewriteDecision returns the cached 64-bit rewrite competition
// decision for a sealed segment matching policyKey (21-bit key). Active
// writable segments, uncached segments, or segments cached under a different
// epoch or policyKey return (SealedRewriteDecision{}, false).
func (f *File) CachedSealedRewriteDecision(policyKey uint32) (dec SealedRewriteDecision, known bool) {
	if f == nil || f.currentWritable.Load() || f.IsCurrentWritable() {
		return SealedRewriteDecision{}, false
	}
	epoch1 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() {
		return SealedRewriteDecision{}, false
	}
	packed := f.sealedRewriteDecision.Load()
	if packed == 0 {
		return SealedRewriteDecision{}, false
	}
	epoch2 := f.sealedCodecFlags.Load() >> sealedCodecEpochShift
	if f.currentWritable.Load() || epoch1 != epoch2 {
		return SealedRewriteDecision{}, false
	}
	epoch16, unpacked, ok := UnpackSealedRewriteDecision(packed)
	if !ok || epoch16 != uint16(epoch1&uint32(sealedRewriteEpochMask)) {
		return SealedRewriteDecision{}, false
	}
	if unpacked.PolicyKey != (policyKey & SealedRewritePolicyKeyMask) {
		return SealedRewriteDecision{}, false
	}
	return unpacked, true
}

// SetCachedSealedRewriteDecision latches a 64-bit rewrite competition decision
// for a sealed segment under policyKey. Active writable segments are never latched.
func (f *File) SetCachedSealedRewriteDecision(policyKey uint32, dec SealedRewriteDecision) bool {
	if epoch, ok := f.SealedCodecEpoch(); ok {
		return f.SetCachedSealedRewriteDecisionIfEpoch(epoch, policyKey, dec)
	}
	return false
}

// SetCachedSealedRewriteDecisionIfEpoch latches a 64-bit rewrite competition
// decision only if the segment remains sealed at the exact epoch captured
// before probing began.
func (f *File) SetCachedSealedRewriteDecisionIfEpoch(epoch uint32, policyKey uint32, dec SealedRewriteDecision) bool {
	if f == nil || f.currentWritable.Load() || f.IsCurrentWritable() {
		return false
	}
	if (f.sealedCodecFlags.Load() >> sealedCodecEpochShift) != epoch {
		return false
	}
	dec.PolicyKey = policyKey & SealedRewritePolicyKeyMask
	packed, ok := PackSealedRewriteDecision(epoch, dec)
	if !ok {
		return false
	}
	f.sealedRewriteDecision.Store(packed)
	if f.currentWritable.Load() || (f.sealedCodecFlags.Load()>>sealedCodecEpochShift) != epoch {
		f.sealedRewriteDecision.CompareAndSwap(packed, 0)
		return false
	}
	return true
}

func (f *File) allowsCompactLeafPayload() bool {
	if f == nil {
		return false
	}
	if !f.compactLeafPayloadAllowedSet {
		return allowsCompactLeafLogPayload(f.ID, f.Path)
	}
	return f.compactLeafPayloadAllowed
}

func (f *File) maybeDecodeLeafLogPayloadTo(payload, dst []byte) ([]byte, bool, bool, error) {
	return maybeDecodeLeafLogPayloadToAllowed(f.allowsCompactLeafPayload(), payload, dst)
}

func (f *File) appendMaybeDecodeLeafLogPayload(dst, payload []byte) ([]byte, error) {
	return appendMaybeDecodeLeafLogPayloadAllowed(f.allowsCompactLeafPayload(), dst, payload)
}

func openFile(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (result *File, retErr error) {
	// registerSegmentLocked admitted this exact original File and both bounded
	// parent operands before invoking the constructor. Standalone legacy users
	// retain the same payload through its actual error receipt.
	vf := &File{
		ID: id, Path: path, dictLookup: dictLookup, templateLookup: templateLookup,
		templateDecodeOpts: templateOpts, templateDefCache: templateCache,
		compactLeafPayloadAllowed:    allowsCompactLeafLogPayload(id, path),
		compactLeafPayloadAllowedSet: true,
		groupedFrameCacheEntries:     defaultGroupedFrameCacheEntries,
		groupedFrameCacheMaxRaw:      defaultGroupedFrameCacheMaxRawBytes,
		groupedFrameCacheMaxBytes:    defaultGroupedFrameCacheMaxBytes,
	}
	vf.mmapData.Store([]byte(nil))
	defer func() {
		var parentErr error
		for i := range vf.constructionParents {
			parentErr = errors.Join(parentErr, vf.closeConstructionParent(i))
		}
		retErr = errors.Join(retErr, parentErr)
		if retErr != nil {
			actual := vf.Close()
			if actual != nil {
				result = vf
				retErr = errors.Join(retErr, actual)
			} else {
				result = nil
			}
		}
	}()
	parent, parentIdentity, err := openRegisteredSegmentParent(path)
	vf.constructionParents[0] = parent
	vf.registeredParentIdentity = parentIdentity
	if err != nil && !errors.Is(err, rootpublication.ErrStableIdentityUnsupported) {
		return nil, err
	}
	supportedParent := err == nil && parent != nil
	vf.File, err = openSegmentReadHandle(path)
	if err != nil {
		return nil, err
	}
	if supportedParent {
		if err := validateRegisteredSegmentParent(path, vf, parent, parentIdentity); err != nil {
			return nil, err
		}
	}
	if info, err := vf.File.Stat(); err == nil {
		sz := info.Size()
		vf.noteVerifiedFileSize(sz)
		if !isLeafLogFileID(id) && sz >= currentWritableColdReopenBytes {
			vf.setReopenedColdPrefixBytes(sz)
		}
	}
	return vf, nil
}

func (f *File) reopenedColdPrefixBytes() int64 {
	if f == nil {
		return 0
	}
	return int64(uint64(f.reopenedColdPrefixHi)<<32 | uint64(f.reopenedColdPrefixLo))
}

func (f *File) setReopenedColdPrefixBytes(sz int64) {
	if f == nil || sz <= 0 {
		return
	}
	const max48 = (uint64(1) << 48) - 1
	u := uint64(sz)
	if u > max48 {
		u = max48
	}
	f.reopenedColdPrefixLo = uint32(u)
	f.reopenedColdPrefixHi = uint16(u >> 32)
}

func atomicMaxInt64(dst *atomic.Int64, val int64) bool {
	for {
		cur := dst.Load()
		if cur >= val {
			return false
		}
		if dst.CompareAndSwap(cur, val) {
			return true
		}
	}
}

// NoteVerifiedFileSize records a monotonic verified physical byte length on f.
func (f *File) NoteVerifiedFileSize(size int64) {
	f.noteVerifiedFileSize(size)
}

func (f *File) noteVerifiedFileSize(size int64) {
	if f == nil || size <= 0 {
		return
	}
	grewFile := atomicMaxInt64(&f.fileSize, size)
	grewVerified := atomicMaxInt64(&f.verifiedFileSize, size)
	if (grewFile || grewVerified) && f.manager != nil && !f.currentWritable.Load() {
		// Checking currentWritable after atomicMaxInt64 ensures a concurrent
		// demoteCurrentWritableLocked (which stores currentWritable=false before
		// computing effectiveMappedFileBytes) cannot miss the growth.
		if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
			f.manager.sealedMmapResidencyDirty[sealedMmapBucketIdx(f.ID)].Store(true)
		}
	}
}

var (
	managerTestHookMu sync.RWMutex
	openSegmentFile   = openFile
	scanSegmentPaths  = listSegments
)

func swapOpenSegmentFileForTest(hook func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error)) (prev func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error)) {
	managerTestHookMu.Lock()
	prev = openSegmentFile
	openSegmentFile = hook
	managerTestHookMu.Unlock()
	return prev
}

func swapScanSegmentPathsForTest(hook func(string) ([]segmentInfo, error)) (prev func(string) ([]segmentInfo, error)) {
	managerTestHookMu.Lock()
	prev = scanSegmentPaths
	scanSegmentPaths = hook
	managerTestHookMu.Unlock()
	return prev
}

func currentOpenSegmentFile() func(path string, id uint32, dictLookup DictLookup, templateLookup TemplateLookup, templateOpts templ.DecodeOptions, templateCache *templateDefCache) (*File, error) {
	managerTestHookMu.RLock()
	hook := openSegmentFile
	managerTestHookMu.RUnlock()
	return hook
}

func currentScanSegmentPaths() func(string) ([]segmentInfo, error) {
	managerTestHookMu.RLock()
	hook := scanSegmentPaths
	managerTestHookMu.RUnlock()
	return hook
}

func (f *File) setCacheRawLocked(raw []byte, pooled bool) {
	if f.cacheRawPooled && cap(f.cacheRaw) > 0 {
		f.stashDecodeScratch(f.cacheRaw)
	}
	f.cacheRaw = raw
	f.cacheRawPooled = pooled
	if raw != nil {
		f.markReadCacheDirty()
	}
}

const (
	fileDecodeScratchSpareKeep      = 2
	fileDecodeScratchRetainMaxBytes = 128 << 10
	// fileDecodeScratchGlobalMaxBytes caps total per-file decodeScratch
	// retention process-wide so multi-DB / many-segment servers do not pin
	// hundreds of MiB in idle per-file stashes. Overflow returns to the
	// bounded global smallDecodeScratchPools.
	fileDecodeScratchGlobalMaxBytes = 8 << 20
)

var fileDecodeScratchGlobalBytes atomic.Int64

func tryReserveFileDecodeScratchGlobal(n int64) bool {
	if n <= 0 {
		return true
	}
	for {
		cur := fileDecodeScratchGlobalBytes.Load()
		if cur+n > fileDecodeScratchGlobalMaxBytes {
			return false
		}
		if fileDecodeScratchGlobalBytes.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

func releaseFileDecodeScratchGlobal(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := fileDecodeScratchGlobalBytes.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if fileDecodeScratchGlobalBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (f *File) stashDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	f.scratchMu.Lock()
	defer f.scratchMu.Unlock()
	f.stashDecodeScratchLocked(buf[:0])
}

func (f *File) stashDecodeScratchLocked(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if f.closed.Load() || f.IsZombie.Load() || cap(buf) > fileDecodeScratchRetainMaxBytes {
		putDecodeScratch(buf)
		return
	}

	// Compute the post-replacement and post-trim buffer layout on the stack so
	// we only reserve the positive net delta against the process-wide budget
	// (allowing a larger buffer to replace a smaller primary with tight
	// headroom) and refund any net decrease cleanly.
	oldTotal := int64(cap(f.decodeScratch))
	for _, spare := range f.decodeScratchSpare {
		oldTotal += int64(cap(spare))
	}

	nextPrimary := f.decodeScratch
	var nextSpares [fileDecodeScratchSpareKeep][]byte
	nextSpareCount := copy(nextSpares[:], f.decodeScratchSpare)
	var evicted [fileDecodeScratchSpareKeep + 2][]byte
	evictedCount := 0

	if cap(nextPrimary) == 0 {
		nextPrimary = buf
	} else {
		candidate := buf
		if cap(candidate) > cap(nextPrimary) {
			nextPrimary, candidate = candidate, nextPrimary
		}
		if nextSpareCount < fileDecodeScratchSpareKeep {
			nextSpares[nextSpareCount] = candidate[:0]
			nextSpareCount++
		} else {
			evicted[evictedCount] = candidate
			evictedCount++
		}
	}

	newTotal := int64(cap(nextPrimary))
	for i := 0; i < nextSpareCount; i++ {
		newTotal += int64(cap(nextSpares[i]))
	}
	for newTotal > fileDecodeScratchRetainMaxBytes && nextSpareCount > 0 {
		nextSpareCount--
		dropped := nextSpares[nextSpareCount]
		nextSpares[nextSpareCount] = nil
		newTotal -= int64(cap(dropped))
		evicted[evictedCount] = dropped
		evictedCount++
	}
	if newTotal > fileDecodeScratchRetainMaxBytes && cap(nextPrimary) > 0 {
		dropped := nextPrimary
		nextPrimary = nil
		newTotal -= int64(cap(dropped))
		evicted[evictedCount] = dropped
		evictedCount++
	}

	delta := newTotal - oldTotal
	if delta > 0 && !tryReserveFileDecodeScratchGlobal(delta) {
		putDecodeScratch(buf)
		return
	}

	f.decodeScratch = nextPrimary
	if nextSpareCount == 0 {
		clear(f.decodeScratchSpare)
		f.decodeScratchSpare = f.decodeScratchSpare[:0]
	} else {
		if cap(f.decodeScratchSpare) < nextSpareCount {
			f.decodeScratchSpare = make([][]byte, nextSpareCount)
		} else {
			if len(f.decodeScratchSpare) > nextSpareCount {
				clear(f.decodeScratchSpare[nextSpareCount:])
			}
			f.decodeScratchSpare = f.decodeScratchSpare[:nextSpareCount]
		}
		copy(f.decodeScratchSpare, nextSpares[:nextSpareCount])
	}
	if delta < 0 {
		releaseFileDecodeScratchGlobal(-delta)
	}
	if f.decodeScratch != nil || len(f.decodeScratchSpare) > 0 {
		f.markReadCacheDirty()
	}
	for i := 0; i < evictedCount; i++ {
		putDecodeScratch(evicted[i])
	}
}

func (f *File) dropDecodeScratchLocked() {
	if f.decodeScratch != nil {
		releaseFileDecodeScratchGlobal(int64(cap(f.decodeScratch)))
		putDecodeScratch(f.decodeScratch)
		f.decodeScratch = nil
	}
	for _, scratch := range f.decodeScratchSpare {
		releaseFileDecodeScratchGlobal(int64(cap(scratch)))
		putDecodeScratch(scratch)
	}
	f.decodeScratchSpare = nil
}

func (f *File) dropDecodeScratch() {
	if f == nil {
		return
	}
	f.scratchMu.Lock()
	f.dropDecodeScratchLocked()
	f.scratchMu.Unlock()
}

func (f *File) tryDropDecodeScratch() bool {
	if f == nil {
		return true
	}
	if !f.scratchMu.TryLock() {
		return false
	}
	f.dropDecodeScratchLocked()
	f.scratchMu.Unlock()
	return true
}

func (f *File) decodeScratchRetainedLocked() (buffers int, bytes uint64) {
	if cap(f.decodeScratch) > 0 {
		buffers++
		bytes += uint64(cap(f.decodeScratch))
	}
	for _, buf := range f.decodeScratchSpare {
		if cap(buf) == 0 {
			continue
		}
		buffers++
		bytes += uint64(cap(buf))
	}
	return buffers, bytes
}

func (f *File) addDecodeScratchStats(stats *DecodeScratchStats) {
	if f == nil || stats == nil {
		return
	}
	f.scratchMu.Lock()
	buffers, bytes := f.decodeScratchRetainedLocked()
	f.scratchMu.Unlock()
	if buffers == 0 {
		return
	}
	stats.FileRetainedFiles++
	stats.FileRetainedBuffers += uint64(buffers)
	stats.FileRetainedBytes += bytes
}

func (f *File) takeDecodeScratch(minCap int) []byte {
	if minCap <= 0 {
		return nil
	}
	// Under concurrent parallel reads, avoid spinning on a single per-file
	// scratch mutex and fall through directly to the P-local sync.Pool.
	if !f.scratchMu.TryLock() {
		return getDecodeScratch(minCap)
	}
	maxCap := math.MaxInt
	if minCap <= math.MaxInt/2 {
		maxCap = minCap * 2
	}
	if maxCap < smallDecodeScratchClassCaps[0] {
		maxCap = smallDecodeScratchClassCaps[0]
	}
	bestIdx := -2
	bestCap := 0
	if c := cap(f.decodeScratch); c >= minCap && c <= maxCap {
		bestIdx = -1
		bestCap = c
	}
	for i := len(f.decodeScratchSpare) - 1; i >= 0; i-- {
		c := cap(f.decodeScratchSpare[i])
		if c < minCap || c > maxCap {
			continue
		}
		if bestIdx == -2 || c < bestCap {
			bestIdx = i
			bestCap = c
		}
	}
	if bestIdx == -1 {
		scratch := f.decodeScratch
		f.decodeScratch = nil
		f.scratchMu.Unlock()
		releaseFileDecodeScratchGlobal(int64(cap(scratch)))
		return scratch[:0]
	}
	if bestIdx >= 0 {
		scratch := f.decodeScratchSpare[bestIdx]
		last := len(f.decodeScratchSpare) - 1
		f.decodeScratchSpare[bestIdx] = f.decodeScratchSpare[last]
		f.decodeScratchSpare[last] = nil
		f.decodeScratchSpare = f.decodeScratchSpare[:last]
		f.scratchMu.Unlock()
		releaseFileDecodeScratchGlobal(int64(cap(scratch)))
		return scratch[:0]
	}
	f.scratchMu.Unlock()
	return getDecodeScratch(minCap)
}

func (f *File) releaseDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	buf = buf[:0]
	if !f.scratchMu.TryLock() {
		putDecodeScratch(buf)
		return
	}
	f.stashDecodeScratchLocked(buf)
	f.scratchMu.Unlock()
}

// tryReleaseDecodeScratch is the strictly non-blocking counterpart used by
// peer grouped-frame cache eviction so eviction never waits on a peer file's
// scratchMu while holding the manager read lock.
func (f *File) tryReleaseDecodeScratch(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	if cap(buf) > maxDecodeScratchKeep {
		putDecodeScratch(buf)
		return
	}
	buf = buf[:0]
	if !f.scratchMu.TryLock() {
		putDecodeScratch(buf)
		return
	}
	f.stashDecodeScratchLocked(buf)
	f.scratchMu.Unlock()
}

func (f *File) resetGroupedFrameCacheLocked() {
	if f == nil {
		return
	}
	old := f.groupedFrameCache.Load()
	f.groupedFrameCache.Store(nil)
	if old == nil {
		return
	}
	old.clear()
	if f.closed.Load() {
		return
	}
	f.groupedFrameCache.Store(newGroupedFrameCache(f, f.groupedFrameCacheEntries, f.groupedFrameCacheMaxRaw, f.groupedFrameCacheMaxBytes, f.groupedFrameCacheBudget))
	f.markReadCacheDirty()
}

func (f *File) resetGroupedFrameCacheIfPresentLocked() {
	if f == nil || f.groupedFrameCache.Load() == nil {
		return
	}
	f.resetGroupedFrameCacheLocked()
}

func (f *File) setGroupedFrameCacheBudget(budget *groupedFrameCacheBudget) {
	f.groupedMu.Lock()
	if f.groupedFrameCacheBudget == budget {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheBudget = budget
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheEntries(entries int) {
	if entries < 0 {
		entries = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheEntries == entries {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheEntries = entries
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheMaxRawBytes(maxRaw int) {
	if maxRaw < 0 {
		maxRaw = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheMaxRaw == maxRaw {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheMaxRaw = maxRaw
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) setGroupedFrameCacheMaxBytes(maxBytes int64) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	f.groupedMu.Lock()
	if f.groupedFrameCacheMaxBytes == maxBytes {
		f.groupedMu.Unlock()
		return
	}
	f.groupedFrameCacheMaxBytes = maxBytes
	f.resetGroupedFrameCacheIfPresentLocked()
	f.groupedMu.Unlock()
}

func (f *File) ensureGroupedFrameCache() *groupedFrameCache {
	if f == nil || f.closed.Load() {
		return nil
	}
	if cache := f.groupedFrameCache.Load(); cache != nil {
		return cache
	}
	f.groupedMu.Lock()
	cache := f.groupedFrameCache.Load()
	if cache == nil && !f.closed.Load() {
		cache = newGroupedFrameCache(f, f.groupedFrameCacheEntries, f.groupedFrameCacheMaxRaw, f.groupedFrameCacheMaxBytes, f.groupedFrameCacheBudget)
		f.groupedFrameCache.Store(cache)
		f.markReadCacheDirty()
	}
	f.groupedMu.Unlock()
	return cache
}

func (f *File) groupedFrameCacheReadByOffsetTo(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	return f.groupedFrameCacheReadByOffsetToWithGrow(start, verifyCRC, ptr, subIndex, dst, false)
}

func (f *File) groupedFrameCacheReadByOffsetToWithGrow(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte, growDst bool) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	return cache.readByOffsetToWithGrow(start, verifyCRC, ptr, subIndex, dst, growDst, f)
}

func (f *File) groupedFrameCacheReadTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	return f.groupedFrameCacheReadToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, false)
}

func (f *File) groupedFrameCacheReadToWithGrow(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, growDst bool) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	return cache.readToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, growDst, f)
}

func (f *File) groupedFrameCacheReadAppend(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte) (out []byte, usedDst bool, err error, hit bool) {
	if f == nil || f.closed.Load() {
		return nil, false, nil, false
	}
	cache := f.groupedFrameCache.Load()
	growDst := len(dst) == 0 && cap(dst) > 0
	return cache.readAppendToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, true, growDst, f)
}

func (f *File) groupedFrameCacheReadBatchAppend(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, ptrs []page.ValuePtr, dst [][]byte, budget *groupedBatchBudget) (hit bool, err error) {
	if f == nil || f.closed.Load() {
		return false, nil
	}
	cache := f.groupedFrameCache.Load()
	return cache.readBatchAppendBounded(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, ptrs, dst, f, budget)
}

func (f *File) groupedFrameCacheStore(start int64, verifyCRC bool, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, 0, k, offsets, raw, pooled)
}

func (f *File) groupedFrameCacheStoreWithRecordLen(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	cache := f.ensureGroupedFrameCache()
	stored := cache.storeWithRecordLen(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled)
	if stored && (f.closed.Load() || f.IsZombie.Load() || f.groupedFrameCache.Load() != cache) {
		// A rare configuration reset/close/zombie raced with admission. The cache took
		// ownership of raw; clear the now-unpublished/closed cache so pooled buffers
		// and budget reservations are released instead of leaking. Keep returning
		// true so callers do not release an already-owned pooled raw buffer again.
		cache.clear()
	}
	return stored
}

func (f *File) groupedFrameCacheStoreCOWVerified(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	cache := f.ensureGroupedFrameCache()
	stored := cache.storeCOWVerified(start, shape, offsets, raw, pooled)
	if stored && (f.closed.Load() || f.IsZombie.Load() || f.groupedFrameCache.Load() != cache) {
		cache.clear()
	}
	return stored
}

func (f *File) groupedFrameCacheStoreCOWVerifiedAndPin(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) (bool, *groupedFrameCache, *groupedFrameRawBuf, COWReadLimits) {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false, nil, nil, COWReadLimits{}
	}
	cache := f.ensureGroupedFrameCache()
	stored, buf, cowLimits := cache.storeCOWVerifiedAndPin(start, shape, offsets, raw, pooled)
	if stored && (f.closed.Load() || f.IsZombie.Load() || f.groupedFrameCache.Load() != cache) {
		// cache.clear() drops the cache slot's reference; when buf != nil, the
		// caller still owns its independent pin (refs >= 1) until Release().
		cache.clear()
	}
	return stored, cache, buf, cowLimits
}

// BorrowVerifiedCOWGroupedValueCached invokes fn with a pin-scoped borrowed
// slice of a verified COW grouped value from this pinned segment's decoded
// grouped-frame cache when its COW certificate satisfies ptr, limits
// (including dictionary credit dominance), and checkShape.
//
// The cache slot's read lock is released before fn is invoked, while an atomic
// buffer pin defers releaseRaw until fn returns. Template-encoded payloads,
// compact-leaf payloads, misses, and policy mismatches return handled=false,
// err=nil so the caller falls back to the canonical decode+copy path.
func (f *File) BorrowVerifiedCOWGroupedValueCached(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	fn func([]byte) error,
) (handled bool, err error) {
	if f == nil || fn == nil || f.ID != ptr.FileID || !page.ValuePtrIsGrouped(ptr) || f.closed.Load() {
		return false, nil
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return false, nil
	}
	if err := f.cowCheckReadSource(ptr, limits, false); err != nil {
		return false, nil
	}
	return cache.readCOWVerifiedBorrowed(ptr, limits, checkShape, fn)
}

// PinVerifiedCOWGroupedFrameCached resolves ptr from this pinned segment's
// decoded grouped-frame cache into cursor-local dst, retaining a single buffer
// pin across subsequent records in the same (FileID, Offset) frame.
//
// matched=true, hit=false reports that the frame is cached but rejected by
// policy/template/compact-leaf checks so the caller should fall back without
// re-decoding the frame. Callers MUST call dst.Release() when done.
func (f *File) PinVerifiedCOWGroupedFrameCached(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst *VerifiedCOWGroupedFramePin,
) (val []byte, matched bool, hit bool) {
	if dst == nil {
		return nil, false, false
	}
	if dst.Match(ptr) {
		v, ok := dst.Value(ptr, limits, checkShape)
		return v, true, ok
	}
	dst.Release()
	if f == nil || f.ID != ptr.FileID || !page.ValuePtrIsGrouped(ptr) || f.closed.Load() {
		return nil, false, false
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return nil, false, false
	}
	if err := f.cowCheckReadSource(ptr, limits, false); err != nil {
		return nil, false, false
	}
	return cache.pinFrameCOWVerified(ptr, limits, checkShape, dst)
}

func (f *File) groupedFrameCacheStats() (hits, misses uint64, entries, capacity int) {
	stats := f.groupedFrameCacheDetailedStats()
	return stats.Hits, stats.Misses, stats.Entries, stats.Capacity
}

func (f *File) groupedFrameCacheDetailedStats() GroupedFrameCacheStats {
	if f == nil {
		return GroupedFrameCacheStats{}
	}
	cache := f.groupedFrameCache.Load()
	if cache == nil {
		return GroupedFrameCacheStats{}
	}
	return cache.stats()
}

func (f *File) groupedFrameCacheAllowsRaw(rawLen int) bool {
	if f == nil || f.closed.Load() || f.IsZombie.Load() {
		return false
	}
	f.groupedMu.Lock()
	entries := f.groupedFrameCacheEntries
	maxRaw := f.groupedFrameCacheMaxRaw
	maxBytes := f.groupedFrameCacheMaxBytes
	f.groupedMu.Unlock()
	if entries <= 0 || rawLen < 0 {
		return false
	}
	if maxRaw > 0 && rawLen > maxRaw {
		return false
	}
	return maxBytes <= 0 || int64(rawLen) <= maxBytes
}

const (
	fileReadCacheDirtyBit    uint32 = 1 << 0
	fileReadCacheDetachedBit uint32 = 1 << 1
	fileReadCacheLockBit     uint32 = 1 << 2
)

var (
	readCacheMarkHookForTest  atomic.Pointer[func()]
	readCacheClearHookForTest atomic.Pointer[func()]
)

func (f *File) lockReadCacheState() uint32 {
	for spins := 0; ; spins++ {
		cur := f.readCacheState.Load()
		if cur&fileReadCacheLockBit == 0 {
			if f.readCacheState.CompareAndSwap(cur, cur|fileReadCacheLockBit) {
				return cur
			}
		}
		if spins&7 == 7 {
			runtime.Gosched()
		}
	}
}

func (f *File) markReadCacheDirty() {
	if f == nil || f.readCacheState.Load()&(fileReadCacheDirtyBit|fileReadCacheDetachedBit) != 0 {
		return
	}
	cur := f.lockReadCacheState()
	next := cur
	if hook := readCacheMarkHookForTest.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if cur&(fileReadCacheDirtyBit|fileReadCacheDetachedBit) == 0 && f.manager != nil {
		f.manager.dirtyReadCacheFiles.Add(1)
		next = cur | fileReadCacheDirtyBit
	}
	f.readCacheState.Store(next)
}

func (f *File) clearReadCacheDirty() {
	if f == nil || f.readCacheState.Load()&(fileReadCacheDirtyBit|fileReadCacheLockBit) == 0 {
		return
	}
	cur := f.lockReadCacheState()
	next := cur &^ fileReadCacheDirtyBit
	if hook := readCacheClearHookForTest.Load(); hook != nil && *hook != nil {
		(*hook)()
	}
	if cur&fileReadCacheDirtyBit != 0 && cur&fileReadCacheDetachedBit == 0 && f.manager != nil {
		f.manager.dirtyReadCacheFiles.Add(-1)
	}
	f.readCacheState.Store(next)
}

func (f *File) detachReadCacheTracking() {
	if f == nil || f.readCacheState.Load()&fileReadCacheDetachedBit != 0 {
		return
	}
	cur := f.lockReadCacheState()
	next := (cur &^ fileReadCacheDirtyBit) | fileReadCacheDetachedBit
	if cur&fileReadCacheDirtyBit != 0 && cur&fileReadCacheDetachedBit == 0 && f.manager != nil {
		f.manager.dirtyReadCacheFiles.Add(-1)
	}
	f.readCacheState.Store(next)
}

func (f *File) reconcileReadCacheDirtyLocked() bool {
	// Caller must hold f.cacheMu and f.scratchMu (in that order).
	hasPrefix := f.cacheRaw != nil || (f.cacheStart.Load() >= 0 && f.cacheK > 0)
	hasScratch := f.decodeScratch != nil || len(f.decodeScratchSpare) > 0
	if hasPrefix || hasScratch || f.groupedFrameCache.Load() != nil {
		f.markReadCacheDirty()
		return true
	}
	f.clearReadCacheDirty()
	if f.groupedFrameCache.Load() != nil {
		f.markReadCacheDirty()
		return true
	}
	return false
}

func (f *File) hasRetainedReadCaches() bool {
	if f == nil || f.readCacheState.Load()&fileReadCacheDirtyBit == 0 {
		return false
	}
	if f.groupedFrameCache.Load() != nil || f.cacheStart.Load() > 0 {
		return true
	}
	if !f.cacheMu.TryLock() {
		return true
	}
	hasPrefix := f.cacheRaw != nil || (f.cacheStart.Load() >= 0 && f.cacheK > 0)
	if hasPrefix {
		f.cacheMu.Unlock()
		return true
	}
	if !f.scratchMu.TryLock() {
		f.cacheMu.Unlock()
		return true
	}
	retained := f.reconcileReadCacheDirtyLocked()
	f.scratchMu.Unlock()
	f.cacheMu.Unlock()
	return retained
}

func (f *File) dropReadCaches() {
	if f == nil {
		return
	}
	f.groupedMu.Lock()
	cache := f.groupedFrameCache.Swap(nil)
	f.groupedMu.Unlock()
	if cache != nil {
		cache.clear()
	}
	f.cacheMu.Lock()
	raw, pooled := f.cacheRaw, f.cacheRawPooled
	f.cacheRaw, f.cacheRawPooled = nil, false
	f.cacheK, f.cacheFlags, f.cacheLen = 0, 0, 0
	f.cacheStart.Store(0)
	f.scratchMu.Lock()
	f.dropDecodeScratchLocked()
	f.reconcileReadCacheDirtyLocked()
	f.scratchMu.Unlock()
	f.cacheMu.Unlock()
	if pooled {
		putDecodeScratch(raw)
	}
}

func (f *File) dropReadCachesNonBlocking() {
	if f == nil {
		return
	}
	groupedCleared := true
	if cache := f.groupedFrameCache.Load(); cache != nil {
		if !cache.clearNonBlocking() {
			groupedCleared = false
		} else if f.groupedMu.TryLock() {
			if !cache.hasRetainedData() {
				f.groupedFrameCache.CompareAndSwap(cache, nil)
			} else {
				groupedCleared = false
			}
			f.groupedMu.Unlock()
		} else {
			groupedCleared = false
		}
	}
	if f.groupedFrameCache.Load() != nil {
		groupedCleared = false
	}
	if !f.cacheMu.TryLock() {
		_ = f.tryDropDecodeScratch()
		return
	}
	raw, pooled := f.cacheRaw, f.cacheRawPooled
	f.cacheRaw, f.cacheRawPooled = nil, false
	f.cacheK, f.cacheFlags, f.cacheLen = 0, 0, 0
	f.cacheStart.Store(0)
	if f.scratchMu.TryLock() {
		f.dropDecodeScratchLocked()
		if groupedCleared && f.groupedFrameCache.Load() == nil {
			f.reconcileReadCacheDirtyLocked()
		}
		f.scratchMu.Unlock()
	}
	f.cacheMu.Unlock()
	if pooled {
		putDecodeScratch(raw)
	}
}

// Close consumes the original physical handles once. Failed mappings and the
// first close result remain on this File; observing Close again never replays
// an already consumed destructor.
func (f *File) Close() error {
	if f == nil {
		return nil
	}
	f.closeMu.Lock()
	defer f.closeMu.Unlock()
	if f.closeAttempted {
		return f.closeErr
	}
	f.closed.Store(true)
	if f.remapRequested.Load() {
		f.closeMu.Unlock()
		f.remapWorkers.Wait()
		f.closeMu.Lock()
		if f.closeAttempted {
			return f.closeErr
		}
	}
	f.closeAttempted = true
	f.dropReadCaches()
	err := errors.Join(f.constructionParentErrors[0], f.constructionParentErrors[1])
	f.remapMu.Lock()
	data, _ := f.mmapData.Load().([]byte)
	f.currentMappingV6 = f.detachMmapOwnerV6Locked(data)
	if f.currentMappingV6.constructor && len(data) != 0 && !f.currentMappingV6.matchesViewV6(data) {
		// Preserve the existing ordinary whole-view cleanup for legacy views;
		// constructor ownership still names the authoritative original extent.
		_ = munmap(data)
	}
	f.mmapData.Store([]byte(nil))
	if closeErr := f.currentMappingV6.closeV6(); closeErr != nil {
		err = errors.Join(err, closeErr)
	} else {
		f.currentMappingV6 = ownedMmapV6{}
	}
	kept := 0
	var remaining uint64
	for i := range f.deadMappings {
		if closeErr := f.deadMappings[i].closeV6(); closeErr != nil {
			err = errors.Join(err, closeErr)
			f.deadMappings[kept] = f.deadMappings[i]
			remaining += uint64(len(f.deadMappings[i].data))
			kept++
		}
	}
	clear(f.deadMappings[kept:])
	f.deadMappings = f.deadMappings[:kept]
	if kept == 0 {
		f.deadMappings = nil
	}
	f.deadMappingsCount.Store(uint64(kept))
	f.deadMappedBytes.Store(remaining)
	f.remapMu.Unlock()
	if f.sharedFile != nil {
		err = errors.Join(err, f.sharedFile.Release())
	} else if f.File != nil {
		err = errors.Join(err, f.File.Close())
	}
	if f.remote != nil && f.remote.closer != nil {
		err = errors.Join(err, f.remote.closer.Close())
	}
	if err != nil {
		f.closeReceipt.file, f.closeReceipt.cause = f, err
		f.closeErr = &f.closeReceipt
		if f.producerMetadata != nil {
			f.producerMetadata.CleanupFailed()
		}
	}
	return f.closeErr
}

func (f *File) Read(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmap(ptr, verifyCRC); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, err
		}
		val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
		if err != nil {
			return nil, err
		}
		return val, nil
	}
	if f.usesPersistentMmap() && f.reopenedColdPrefixBytes() > 0 && ptr.Offset >= 4 && !f.skipMmapForReopenedColdOffset(int64(ptr.Offset-4)) {
		data, _ := f.mmapData.Load().([]byte)
		if data == nil || !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
			if f.remapToFileSize() {
				if val, err, ok := f.readViaMmap(ptr, verifyCRC); ok {
					f.recordMmapReadHit(ptr.Offset)
					if err != nil {
						return nil, err
					}
					val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
					if err != nil {
						return nil, err
					}
					return val, nil
				}
			}
		}
	}
	data, _ := f.mmapData.Load().([]byte)
	if data != nil && deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
		f.mmapReadMissDeadMappingCap.Add(1)
	}
	if page.ValuePtrIsGrouped(ptr) {
		if val, _, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, verifyCRC, nil); ok {
			if err != nil {
				return nil, err
			}
			val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDict(ptr, verifyCRC)
}

func (f *File) ReadUnsafe(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, err
		}
		val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
		if err != nil {
			return nil, err
		}
		return val, nil
	}
	if !f.usesPersistentMmap() {
		if f.tryEnableSealedLazyMmap() {
			if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
				f.recordMmapReadHit(ptr.Offset)
				if err != nil {
					return nil, err
				}
				val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
				if err != nil {
					return nil, err
				}
				return val, nil
			}
		}
		if page.ValuePtrIsGrouped(ptr) {
			if val, _, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, verifyCRC, nil); ok {
				if err != nil {
					return nil, err
				}
				val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
				if err != nil {
					return nil, err
				}
				return val, nil
			}
		}
		f.mmapReadFallbackReadAt.Add(1)
		return f.readAtWithDict(ptr, verifyCRC)
	}
	// Avoid per-read Stat/lock churn once we have exhausted the dead-mapping
	// budget: remapToFileSize won't be able to grow the mapping safely again.
	if ptr.Offset < 4 || !f.skipMmapForReopenedColdOffset(int64(ptr.Offset-4)) {
		data, _ := f.mmapData.Load().([]byte)
		if !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
			f.remapToFileSize()
			if val, err, ok := f.readViaMmapView(ptr, verifyCRC); ok {
				f.recordMmapReadHit(ptr.Offset)
				if err != nil {
					return nil, err
				}
				val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
				if err != nil {
					return nil, err
				}
				return val, nil
			}
		} else {
			f.mmapReadMissDeadMappingCap.Add(1)
		}
	}
	if page.ValuePtrIsGrouped(ptr) {
		if val, _, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, verifyCRC, nil); ok {
			if err != nil {
				return nil, err
			}
			val, _, _, err = f.maybeDecodeLeafLogPayloadTo(val, nil)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDict(ptr, verifyCRC)
}

// ReadUnsafeTo is like ReadUnsafe, but it may return a slice backed by dst
// when dst has enough capacity for the decoded value. Callers must keep dst
// alive and avoid reusing it while they use the returned slice when usedDst is true.
func (f *File) ReadUnsafeTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, bool, error) {
	return f.ReadUnsafeToWithWindow(ptr, verifyCRC, dst, nil)
}

// ReadUnsafeToWithWindow behaves like ReadUnsafeTo and optionally uses a
// caller-owned ReadAheadWindow on the unmapped ReadAt fallback path to
// coalesce sequential/reverse scans without enabling writable-file mmap.
func (f *File) ReadUnsafeToWithWindow(ptr page.ValuePtr, verifyCRC bool, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	if f == nil || f.readerAt() == nil {
		return nil, false, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, false, err
	}
	if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
		f.recordMmapReadHit(ptr.Offset)
		if err != nil {
			return nil, false, err
		}
		val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
		if err != nil {
			return nil, false, err
		}
		if compactDecoded {
			return val, compactUsedDst, nil
		}
		return val, usedDst, nil
	}
	if !f.usesPersistentMmap() {
		// When the caller supplies a ReadAheadWindow (e.g. bulk maintenance scans),
		// avoid faulting/evicting sealed lazy mmaps or issuing unbuffered
		// grouped-frame preads that bypass the window.
		if win == nil {
			if f.tryEnableSealedLazyMmap() {
				if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
					f.recordMmapReadHit(ptr.Offset)
					if err != nil {
						return nil, false, err
					}
					val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
					if err != nil {
						return nil, false, err
					}
					if compactDecoded {
						return val, compactUsedDst, nil
					}
					return val, usedDst, nil
				}
			}
			if page.ValuePtrIsGrouped(ptr) {
				if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, verifyCRC, dst); ok {
					if err != nil {
						return nil, false, err
					}
					val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
					if err != nil {
						return nil, false, err
					}
					if compactDecoded {
						return val, compactUsedDst, nil
					}
					return val, usedDst, nil
				}
			}
		}
		f.mmapReadFallbackReadAt.Add(1)
		return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, win)
	}
	// Avoid per-read Stat/lock churn once we have exhausted the dead-mapping
	// budget: remapToFileSize won't be able to grow the mapping safely again.
	if ptr.Offset < 4 || !f.skipMmapForReopenedColdOffset(int64(ptr.Offset-4)) {
		data, _ := f.mmapData.Load().([]byte)
		if !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
			f.remapToFileSize()
			if val, usedDst, err, ok := f.readViaMmapViewTo(ptr, verifyCRC, dst); ok {
				f.recordMmapReadHit(ptr.Offset)
				if err != nil {
					return nil, false, err
				}
				val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
				if err != nil {
					return nil, false, err
				}
				if compactDecoded {
					return val, compactUsedDst, nil
				}
				return val, usedDst, nil
			}
		} else {
			f.mmapReadMissDeadMappingCap.Add(1)
		}
	}
	if win == nil && page.ValuePtrIsGrouped(ptr) {
		if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerify(ptr, verifyCRC, dst); ok {
			if err != nil {
				return nil, false, err
			}
			val, compactUsedDst, compactDecoded, err := f.maybeDecodeLeafLogPayloadTo(val, dst)
			if err != nil {
				return nil, false, err
			}
			if compactDecoded {
				return val, compactUsedDst, nil
			}
			return val, usedDst, nil
		}
	}
	f.mmapReadFallbackReadAt.Add(1)
	return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, win)
}

// readGroupedCompressedFromFileTo handles grouped+compressed reads on the
// non-mmap fallback path while reusing File grouped-frame cache entries.
//
// ok=false means the caller should fall back to the generic ReadAtWithDictTo
// decoder path (for non-grouped or uncompressed cases).
func (f *File) readGroupedCompressedFromFileTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error, bool) {
	return f.readGroupedCompressedFromFileToVerify(ptr, false, dst)
}

const maxUnverifiedGroupedSinglePreadBytes = 256 << 10

var preadScratchPools = [4]sync.Pool{
	{New: func() any { b := make([]byte, 4<<10); return &b }},
	{New: func() any { b := make([]byte, 16<<10); return &b }},
	{New: func() any { b := make([]byte, 32<<10); return &b }},
	{New: func() any { b := make([]byte, 64<<10); return &b }},
}

func getPreadScratch(n int) (*[]byte, []byte) {
	switch {
	case n <= 4<<10:
		p := preadScratchPools[0].Get().(*[]byte)
		return p, (*p)[:n]
	case n <= 16<<10:
		p := preadScratchPools[1].Get().(*[]byte)
		return p, (*p)[:n]
	case n <= 32<<10:
		p := preadScratchPools[2].Get().(*[]byte)
		return p, (*p)[:n]
	case n <= 64<<10:
		p := preadScratchPools[3].Get().(*[]byte)
		return p, (*p)[:n]
	default:
		s := getDecodeScratch(n)
		return nil, s[:n]
	}
}

func putPreadScratch(p *[]byte, s []byte) {
	if p == nil {
		putDecodeScratch(s)
		return
	}
	switch cap(*p) {
	case 4 << 10:
		preadScratchPools[0].Put(p)
	case 16 << 10:
		preadScratchPools[1].Put(p)
	case 32 << 10:
		preadScratchPools[2].Put(p)
	case 64 << 10:
		preadScratchPools[3].Put(p)
	}
}

//go:noinline
func (f *File) readGroupedCompressedSlowFromFileToVerify(ptr page.ValuePtr, verifyCRC bool, dst []byte) (res []byte, usedDst bool, retErr error, ok bool) {
	return f.readGroupedCompressedSlowFromFileToVerifyWithGrow(ptr, verifyCRC, dst, false)
}

//go:noinline
func (f *File) readGroupedCompressedSlowFromFileToVerifyWithGrow(ptr page.ValuePtr, verifyCRC bool, dst []byte, growDst bool) (res []byte, usedDst bool, retErr error, ok bool) {
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))

	if !verifyCRC {
		// Unchecked grouped fallback: probe only the record header + frame
		// header (32 bytes) so plain grouped frames stay on the sparse route
		// without pulling in the full frame payload.
		var hdrAndFrame [HeaderSize + FrameHeaderSize]byte
		n, readErr := f.readAt(hdrAndFrame[:], start)
		if readErr != nil && n < HeaderSize {
			return nil, false, readErr, true
		}
		header := hdrAndFrame[:HeaderSize]
		if header[4] != Version {
			return nil, false, ErrCorrupt, true
		}
		if header[5]&recordFlagGrouped == 0 {
			return nil, false, nil, false
		}
		valueLen := binary.LittleEndian.Uint32(header[16:20])
		if recordSizeExceedsMax(valueLen) {
			return nil, false, ErrRecordTooLarge, true
		}
		expectedLen := uint32(headerWithoutCRC) + valueLen
		if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
			return nil, false, ErrCorrupt, true
		}
		if int(valueLen) < FrameHeaderSize {
			return nil, false, ErrCorrupt, true
		}
		if readErr != nil && n < HeaderSize+FrameHeaderSize {
			return nil, false, readErr, true
		}
		frameHeader := hdrAndFrame[HeaderSize:]
		if frameHeader[0] != FrameVersion {
			return nil, false, ErrCorrupt, true
		}
		k := int(frameHeader[2])
		if k <= 0 || k > MaxFrameK {
			return nil, false, ErrCorrupt, true
		}
		if frameHeader[1]&frameFlagEncoded == 0 {
			return nil, false, nil, false
		}
		return f.finishGroupedEncodedRemainderToWithGrow(start, false, expectedLen, valueLen, frameHeader, k, subIndex, false, dst, growDst)
	}

	header := getHeaderScratch()
	defer putHeaderScratch(header)
	if _, err := f.readAt(header[:], start); err != nil {
		return nil, false, err, true
	}
	if header[4] != Version {
		return nil, false, ErrCorrupt, true
	}
	if header[5]&recordFlagGrouped == 0 {
		return nil, false, nil, false
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, false, ErrRecordTooLarge, true
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, false, ErrCorrupt, true
	}
	if int(valueLen) < FrameHeaderSize {
		return nil, false, ErrCorrupt, true
	}
	payloadScratch := getDecodeScratch(int(valueLen))
	verifiedPayload := payloadScratch[:valueLen]
	defer putDecodeScratch(payloadScratch)
	if _, err := f.readAt(verifiedPayload, start+HeaderSize); err != nil {
		return nil, false, err, true
	}
	f.noteRecordCRCCheckAt(uint64(start))
	if crc.ChecksumParts(header[4:], verifiedPayload) != binary.LittleEndian.Uint32(header[:4]) {
		return nil, false, ErrCorrupt, true
	}

	frameHeader := verifiedPayload[:FrameHeaderSize]
	if frameHeader[0] != FrameVersion {
		return nil, false, ErrCorrupt, true
	}
	k := int(frameHeader[2])
	if k <= 0 || k > MaxFrameK {
		return nil, false, ErrCorrupt, true
	}
	encoded := frameHeader[1]&frameFlagEncoded != 0
	if frameHeader[1]&FrameFlagEncrypted != 0 && f.cipher == nil {
		return nil, false, crypto.ErrMissingKeyRing, true
	}

	if subIndex < 0 || subIndex >= k {
		return nil, false, ErrCorrupt, true
	}
	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if int(valueLen) < prefixLen {
		return nil, false, ErrCorrupt, true
	}

	prefix := verifiedPayload[:prefixLen]
	for ridOff, i := FrameHeaderSize, 0; i < k; i, ridOff = i+1, ridOff+8 {
		if binary.LittleEndian.Uint64(prefix[ridOff:ridOff+8]) == 0 {
			return nil, false, ErrCorrupt, true
		}
	}

	var offsets [MaxFrameK + 1]uint32
	off := FrameHeaderSize + ridBytes
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(prefix[off : off+4])
		if cur < prev {
			return nil, false, ErrCorrupt, true
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, false, ErrRecordTooLarge, true
	}
	valStart := offsets[subIndex]
	valEnd := offsets[subIndex+1]
	if valEnd < valStart || valEnd > rawLen {
		return nil, false, ErrCorrupt, true
	}
	cacheableRaw := encoded && f.groupedFrameCacheAllowsRaw(int(rawLen))
	if encoded {
		if out, usedDst, err, hit := f.groupedFrameCacheReadToWithGrow(start, true, k, &offsets, rawLen, subIndex, dst, growDst); hit {
			return out, usedDst, err, true
		}
	}

	frame := FrameHeader{
		Version:  frameHeader[0],
		Flags:    frameHeader[1],
		K:        uint8(k),
		Reserved: frameHeader[3],
		DictID:   binary.LittleEndian.Uint64(frameHeader[4:12]),
	}
	return f.finishGroupedFromPayloadToWithGrow(start, true, expectedLen, k, offsets, frame, encoded, cacheableRaw, rawLen, valStart, valEnd, verifiedPayload[prefixLen:], dst, growDst)
}

func (f *File) finishGroupedEncodedRemainderTo(start int64, verifyCRC bool, expectedLen, valueLen uint32, frameHeader []byte, k, subIndex int, publishPrefixCache bool, dst []byte) ([]byte, bool, error, bool) {
	return f.finishGroupedEncodedRemainderToWithGrow(start, verifyCRC, expectedLen, valueLen, frameHeader, k, subIndex, publishPrefixCache, dst, false)
}

func (f *File) finishGroupedEncodedRemainderToWithGrow(start int64, verifyCRC bool, expectedLen, valueLen uint32, frameHeader []byte, k, subIndex int, publishPrefixCache bool, dst []byte, growDst bool) ([]byte, bool, error, bool) {
	if frameHeader[1]&FrameFlagEncrypted != 0 && f.cipher == nil {
		return nil, false, crypto.ErrMissingKeyRing, true
	}
	if subIndex < 0 || subIndex >= k {
		return nil, false, ErrCorrupt, true
	}
	ridBytes := k * 8
	offsetBytes := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytes + offsetBytes
	if int(valueLen) < prefixLen {
		return nil, false, ErrCorrupt, true
	}
	remLen := int(valueLen) - FrameHeaderSize
	remPoolPtr, rem := getPreadScratch(remLen)
	defer putPreadScratch(remPoolPtr, rem)
	if _, err := f.readAt(rem, start+HeaderSize+FrameHeaderSize); err != nil {
		return nil, false, err, true
	}
	for ridOff, i := 0, 0; i < k; i, ridOff = i+1, ridOff+8 {
		if binary.LittleEndian.Uint64(rem[ridOff:ridOff+8]) == 0 {
			return nil, false, ErrCorrupt, true
		}
	}
	var offsets [MaxFrameK + 1]uint32
	off := ridBytes
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := binary.LittleEndian.Uint32(rem[off : off+4])
		if cur < prev {
			return nil, false, ErrCorrupt, true
		}
		offsets[i] = cur
		prev = cur
		off += 4
	}
	rawLen := offsets[k]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, false, ErrRecordTooLarge, true
	}
	valStart := offsets[subIndex]
	valEnd := offsets[subIndex+1]
	if valEnd < valStart || valEnd > rawLen {
		return nil, false, ErrCorrupt, true
	}
	if publishPrefixCache {
		f.cacheMu.Lock()
		f.cacheK = k
		f.cacheFlags = frameHeader[1]
		f.cacheLen = prefixLen
		f.cacheOffs = offsets
		f.setCacheRawLocked(nil, false)
		f.cacheStart.Store(start)
		if k > 0 {
			f.markReadCacheDirty()
		}
		f.cacheMu.Unlock()
	}
	if out, usedDst, err, hit := f.groupedFrameCacheReadToWithGrow(start, verifyCRC, k, &offsets, rawLen, subIndex, dst, growDst); hit {
		return out, usedDst, err, true
	}
	cacheableRaw := f.groupedFrameCacheAllowsRaw(int(rawLen))
	frame := FrameHeader{
		Version:  frameHeader[0],
		Flags:    frameHeader[1],
		K:        uint8(k),
		Reserved: frameHeader[3],
		DictID:   binary.LittleEndian.Uint64(frameHeader[4:12]),
	}
	return f.finishGroupedFromPayloadToWithGrow(start, verifyCRC, expectedLen, k, offsets, frame, true, cacheableRaw, rawLen, valStart, valEnd, rem[ridBytes+offsetBytes:], dst, growDst)
}

func (f *File) finishGroupedFromPayloadTo(start int64, verifyCRC bool, expectedLen uint32, k int, offsets [MaxFrameK + 1]uint32, frame FrameHeader, encoded, cacheableRaw bool, rawLen, valStart, valEnd uint32, framePayload []byte, dst []byte) ([]byte, bool, error, bool) {
	return f.finishGroupedFromPayloadToWithGrow(start, verifyCRC, expectedLen, k, offsets, frame, encoded, cacheableRaw, rawLen, valStart, valEnd, framePayload, dst, false)
}

func (f *File) finishGroupedFromPayloadToWithGrow(start int64, verifyCRC bool, expectedLen uint32, k int, offsets [MaxFrameK + 1]uint32, frame FrameHeader, encoded, cacheableRaw bool, rawLen, valStart, valEnd uint32, framePayload []byte, dst []byte, growDst bool) ([]byte, bool, error, bool) {
	var splitErr error
	framePayload, _, splitErr = stripFrameSummaryTrailerBytes(framePayload, frame.Flags)
	if splitErr != nil {
		return nil, false, splitErr, true
	}
	if !encoded && uint32(len(framePayload)) != rawLen {
		return nil, false, ErrCorrupt, true
	}

	raw := framePayload
	var decodeScratch []byte
	pooledRaw := false
	lockedLargeDecode := false
	unlockLargeDecode := func() {
		if lockedLargeDecode {
			lockedLargeDecode = false
			largeEncodedFrameDecodeMu.Unlock()
		}
	}
	var err error
	if encoded {
		dictLookup := f.dictLookup
		if rawLen > parallelPreadMaxTaskHintBytes {
			if frame.DictID != 0 && dictLookup != nil {
				dictBytes, dictErr := dictLookup(frame.DictID)
				if dictErr != nil {
					return nil, false, dictErr, true
				}
				dictLookup = func(uint64) ([]byte, error) { return dictBytes, nil }
			}
			largeEncodedFrameDecodeMu.Lock()
			lockedLargeDecode = true
		}
		decodeScratch = f.takeDecodeScratch(decodeScratchCapForFrame(frame, rawLen))
		pooledRaw = true
		raw, err = decodeFramePayloadWithCipherTo(frame, framePayload, dictLookup, f.cipher, f.ID, uint64(start), rawLen, decodeScratch)
	}
	defer unlockLargeDecode()
	if err != nil {
		if pooledRaw {
			f.releaseDecodeScratch(decodeScratch)
		}
		return nil, false, err, true
	}
	if uint32(len(raw)) != rawLen {
		if pooledRaw {
			f.releaseDecodeScratch(raw)
		}
		return nil, false, ErrCorrupt, true
	}
	val := raw[valStart:valEnd]
	if f.templateLookup != nil && templ.IsEncodedPayload(val) {
		encodedVal := append([]byte(nil), val...)
		cachedRaw := false
		if cacheableRaw {
			cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
		}
		if pooledRaw && !cachedRaw {
			f.releaseDecodeScratch(raw)
		}
		unlockLargeDecode()
		decoded, err := templ.DecodePayloadAppend(nil, encodedVal, func(id uint64) (templ.TemplateDef, error) {
			return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
		}, f.templateDecodeOpts)
		if err != nil {
			return nil, false, err, true
		}
		return decoded, false, nil, true
	}

	if dst != nil && cap(dst) >= len(val) {
		out := dst[:len(val)]
		copy(out, val)
		cachedRaw := false
		if cacheableRaw {
			cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
		}
		if pooledRaw && !cachedRaw {
			f.releaseDecodeScratch(raw)
		}
		return out, true, nil, true
	}
	out := allocGroupedReadBuf(dst, 0, len(val), growDst)
	copy(out, val)
	cachedRaw := false
	if cacheableRaw {
		cachedRaw = f.groupedFrameCacheStoreWithRecordLen(start, verifyCRC, expectedLen, k, offsets, raw, pooledRaw)
	}
	if pooledRaw && !cachedRaw {
		f.releaseDecodeScratch(raw)
	}
	return out, false, nil, true
}

func (f *File) readGroupedCompressedFromFileToVerify(ptr page.ValuePtr, verifyCRC bool, dst []byte) (res []byte, usedDst bool, retErr error, ok bool) {
	return f.readGroupedCompressedFromFileToVerifyModeWithGrow(ptr, verifyCRC, false, dst, false)
}

func (f *File) readGroupedCompressedFromFileToVerifyMode(ptr page.ValuePtr, verifyCRC, knownEncoded bool, dst []byte) (res []byte, usedDst bool, retErr error, ok bool) {
	return f.readGroupedCompressedFromFileToVerifyModeWithGrow(ptr, verifyCRC, knownEncoded, dst, false)
}

func (f *File) readGroupedCompressedFromFileToVerifyModeWithGrow(ptr page.ValuePtr, verifyCRC, knownEncoded bool, dst []byte, growDst bool) (res []byte, usedDst bool, retErr error, ok bool) {
	if f == nil || f.readerAt() == nil {
		return nil, false, errors.New("valuelog: nil file"), true
	}
	if ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, false, nil, false
	}

	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	if !verifyCRC {
		if out, usedDst, err, hit := f.groupedFrameCacheReadByOffsetToWithGrow(start, false, ptr, subIndex, dst, growDst); hit {
			return out, usedDst, err, true
		}
	}
	defer func() {
		if ok {
			f.mmapReadFallbackReadAt.Add(1)
		}
	}()

	// Single exact-length pread64 fast path using the pointer's record-length
	// hint: avoids a 20-byte header pread followed by a contiguous payload
	// pread (which doubles syscalls and tricks Linux ondemand_readahead into
	// sequential readahead on random cold lookups). Only pull the full record
	// before inspecting frameHeader when verifying CRC or when the frame is
	// already known to be encoded; unchecked plain frames stay on the sparse route.
	if hint := page.ValuePtrRecordLength(ptr); hint > uint32(headerWithoutCRC) {
		hintValueLen := hint - uint32(headerWithoutCRC)
		if !recordSizeExceedsMax(hintValueLen) && (verifyCRC || (knownEncoded && hint <= maxUnverifiedGroupedSinglePreadBytes)) {
			totalLen := HeaderSize + int(hintValueLen)
			recPoolPtr, rec := getPreadScratch(totalLen)
			if _, err := f.readAt(rec, start); err == nil {
				defer putPreadScratch(recPoolPtr, rec)
				headerBytes := rec[:HeaderSize]
				if headerBytes[4] != Version {
					return nil, false, ErrCorrupt, true
				}
				if headerBytes[5]&recordFlagGrouped == 0 {
					return nil, false, nil, false
				}
				valueLen := binary.LittleEndian.Uint32(headerBytes[16:20])
				if recordSizeExceedsMax(valueLen) {
					return nil, false, ErrRecordTooLarge, true
				}
				expectedLen := uint32(headerWithoutCRC) + valueLen
				if expectedLen != hint {
					return nil, false, ErrCorrupt, true
				}
				if int(valueLen) < FrameHeaderSize {
					return nil, false, ErrCorrupt, true
				}
				if verifyCRC {
					f.noteRecordCRCCheckAt(uint64(start))
					if crc.Checksum(rec[4:]) != binary.LittleEndian.Uint32(headerBytes[:4]) {
						return nil, false, ErrCorrupt, true
					}
				}
				fullPayload := rec[HeaderSize:]
				frameHeader := fullPayload[:FrameHeaderSize]
				if frameHeader[0] != FrameVersion {
					return nil, false, ErrCorrupt, true
				}
				k := int(frameHeader[2])
				if k <= 0 || k > MaxFrameK {
					return nil, false, ErrCorrupt, true
				}
				encoded := frameHeader[1]&frameFlagEncoded != 0
				if !encoded && !verifyCRC {
					return nil, false, nil, false
				}
				if frameHeader[1]&FrameFlagEncrypted != 0 && f.cipher == nil {
					return nil, false, crypto.ErrMissingKeyRing, true
				}
				if subIndex < 0 || subIndex >= k {
					return nil, false, ErrCorrupt, true
				}
				ridBytes := k * 8
				offsetBytes := (k + 1) * 4
				prefixLen := FrameHeaderSize + ridBytes + offsetBytes
				if int(valueLen) < prefixLen {
					return nil, false, ErrCorrupt, true
				}
				prefix := fullPayload[:prefixLen]
				for ridOff, i := FrameHeaderSize, 0; i < k; i, ridOff = i+1, ridOff+8 {
					if binary.LittleEndian.Uint64(prefix[ridOff:ridOff+8]) == 0 {
						return nil, false, ErrCorrupt, true
					}
				}
				var offsets [MaxFrameK + 1]uint32
				off := FrameHeaderSize + ridBytes
				prev := uint32(0)
				for i := 0; i < k+1; i++ {
					cur := binary.LittleEndian.Uint32(prefix[off : off+4])
					if cur < prev {
						return nil, false, ErrCorrupt, true
					}
					offsets[i] = cur
					prev = cur
					off += 4
				}
				rawLen := offsets[k]
				if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
					return nil, false, ErrRecordTooLarge, true
				}
				valStart := offsets[subIndex]
				valEnd := offsets[subIndex+1]
				if valEnd < valStart || valEnd > rawLen {
					return nil, false, ErrCorrupt, true
				}
				if encoded {
					if out, usedDst, err, hit := f.groupedFrameCacheReadToWithGrow(start, verifyCRC, k, &offsets, rawLen, subIndex, dst, growDst); hit {
						return out, usedDst, err, true
					}
				}
				cacheableRaw := encoded && f.groupedFrameCacheAllowsRaw(int(rawLen))
				frame := FrameHeader{
					Version:  frameHeader[0],
					Flags:    frameHeader[1],
					K:        uint8(k),
					Reserved: frameHeader[3],
					DictID:   binary.LittleEndian.Uint64(frameHeader[4:12]),
				}
				return f.finishGroupedFromPayloadToWithGrow(start, verifyCRC, expectedLen, k, offsets, frame, encoded, cacheableRaw, rawLen, valStart, valEnd, fullPayload[prefixLen:], dst, growDst)
			}
			putPreadScratch(recPoolPtr, rec)
		}
	}

	return f.readGroupedCompressedSlowFromFileToVerifyWithGrow(ptr, verifyCRC, dst, growDst)
}

func (f *File) ReadAppend(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	if val, err, ok := f.readViaMmapAppend(ptr, verifyCRC, dst); ok {
		f.recordMmapReadHit(ptr.Offset)
		return val, err
	}
	if !f.usesPersistentMmap() {
		if f.tryEnableSealedLazyMmap() {
			if val, err, ok := f.readViaMmapAppend(ptr, verifyCRC, dst); ok {
				f.recordMmapReadHit(ptr.Offset)
				return val, err
			}
		}
	} else if f.reopenedColdPrefixBytes() > 0 && ptr.Offset >= 4 && !f.skipMmapForReopenedColdOffset(int64(ptr.Offset-4)) {
		data, _ := f.mmapData.Load().([]byte)
		if data == nil || !deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
			if f.remapToFileSize() {
				if val, err, ok := f.readViaMmapAppend(ptr, verifyCRC, dst); ok {
					f.recordMmapReadHit(ptr.Offset)
					return val, err
				}
			}
		}
	}
	return f.readAppendFromFile(ptr, verifyCRC, dst)
}

func (f *File) readAppendFromFile(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	growDst := len(dst) == 0 && cap(dst) > 0
	if verifyCRC {
		if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerifyModeWithGrow(ptr, true, false, dst[len(dst):cap(dst)], growDst); ok {
			if err != nil {
				return nil, err
			}
			if !usedDst {
				noteGrowReadAppendCompressedFallback(len(val))
				noteGrowReadAppendCompressedFallbackDst(dst, len(val))
				if len(dst) == 0 {
					out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
					return out, err
				}
			}
			return f.appendMaybeDecodeLeafLogPayload(dst, val)
		}
	}
	// Fast path (bench/unsafe reads): grouped + no CRC.
	// Unchecked plain frames remain on the sparse route (metadata + requested
	// value only), while known-encoded frames use the single exact-length pread.
	if !verifyCRC && page.ValuePtrIsGrouped(ptr) && ptr.Offset >= 4 {
		start := int64(ptr.Offset - 4)
		subIndex := int(page.ValuePtrSubIndex(ptr))
		if val, usedDst, err, hit := f.groupedFrameCacheReadByOffsetToWithGrow(start, false, ptr, subIndex, dst[len(dst):cap(dst)], growDst); hit {
			if err != nil {
				return nil, err
			}
			if !usedDst {
				noteGrowReadAppendCompressedFallback(len(val))
				noteGrowReadAppendCompressedFallbackDst(dst, len(val))
				if len(dst) == 0 {
					out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
					return out, err
				}
			}
			return f.appendMaybeDecodeLeafLogPayload(dst, val)
		}

		frameOff := start + HeaderSize

		// Consult single-frame prefix cache before reading from disk so
		// known-encoded frames take the single exact-length pread and repeated
		// reads into a plain frame read only the 20B header + requested value.
		var (
			cachedPlainHit   bool
			cachedEncodedHit bool
			cachedPrefixLen  int
			cachedValStart   uint32
			cachedValEnd     uint32
			cachedRawLen     uint32
		)
		if f.cacheStart.Load() == start {
			f.cacheMu.RLock()
			if f.cacheStart.Load() == start && f.cacheK > 0 {
				if f.cacheFlags&frameFlagEncoded != 0 {
					cachedEncodedHit = true
				} else if f.cacheLen > 0 && subIndex < f.cacheK && f.cacheFlags&FrameFlagHasValuePtrSummary == 0 {
					cachedPlainHit = true
					cachedPrefixLen = f.cacheLen
					cachedValStart = f.cacheOffs[subIndex]
					cachedValEnd = f.cacheOffs[subIndex+1]
					cachedRawLen = f.cacheOffs[f.cacheK]
				}
			}
			f.cacheMu.RUnlock()
		}

		if cachedEncodedHit {
			if val, usedDst, err, ok := f.readGroupedCompressedFromFileToVerifyModeWithGrow(ptr, false, true, dst[len(dst):cap(dst)], growDst); ok {
				if err != nil {
					return nil, err
				}
				if !usedDst {
					noteGrowReadAppendCompressedFallback(len(val))
					noteGrowReadAppendCompressedFallbackDst(dst, len(val))
					if len(dst) == 0 {
						out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
						return out, err
					}
				}
				return f.appendMaybeDecodeLeafLogPayload(dst, val)
			}
		}

		if cachedPlainHit {
			var header [HeaderSize]byte
			if _, err := f.readAt(header[:], start); err != nil {
				return nil, err
			}
			if header[4] != Version || header[5]&recordFlagGrouped == 0 {
				return nil, ErrCorrupt
			}
			valueLen := binary.LittleEndian.Uint32(header[16:20])
			if recordSizeExceedsMax(valueLen) {
				return nil, ErrRecordTooLarge
			}
			expectedLen := uint32(headerWithoutCRC) + valueLen
			if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
				return nil, ErrCorrupt
			}
			if cachedValEnd < cachedValStart || cachedValEnd > cachedRawLen {
				return nil, ErrCorrupt
			}
			if cachedPrefixLen+int(cachedRawLen) != int(valueLen) {
				return nil, ErrCorrupt
			}
			f.mmapReadFallbackReadAt.Add(1)
			return f.appendPayloadFromFile(dst, frameOff+int64(cachedPrefixLen)+int64(cachedValStart), int(cachedValEnd-cachedValStart))
		}

		// Cache miss: probe record header + frame header (32 bytes) in 1 ReadAt
		// to determine whether the frame is plain (sparse) or encoded.
		var hdrAndFrame [HeaderSize + FrameHeaderSize]byte
		n, readErr := f.readAt(hdrAndFrame[:], start)
		if readErr != nil && n < HeaderSize {
			return nil, readErr
		}
		header := hdrAndFrame[:HeaderSize]
		if header[4] != Version || header[5]&recordFlagGrouped == 0 {
			return nil, ErrCorrupt
		}
		valueLen := binary.LittleEndian.Uint32(header[16:20])
		if recordSizeExceedsMax(valueLen) {
			return nil, ErrRecordTooLarge
		}
		expectedLen := uint32(headerWithoutCRC) + valueLen
		if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
			return nil, ErrCorrupt
		}
		if int(valueLen) < FrameHeaderSize {
			return nil, ErrCorrupt
		}
		if readErr != nil && n < HeaderSize+FrameHeaderSize {
			return nil, readErr
		}
		frameHeader := hdrAndFrame[HeaderSize:]
		if frameHeader[0] != FrameVersion {
			return nil, ErrCorrupt
		}
		k := int(frameHeader[2])
		if k <= 0 || k > MaxFrameK {
			return nil, ErrCorrupt
		}
		fFlags := frameHeader[1]
		if fFlags&frameFlagEncoded != 0 {
			f.mmapReadFallbackReadAt.Add(1)
			val, usedDst, err, ok := f.finishGroupedEncodedRemainderToWithGrow(start, false, expectedLen, valueLen, frameHeader, k, subIndex, true, dst[len(dst):cap(dst)], growDst)
			if ok {
				if err != nil {
					return nil, err
				}
				if !usedDst {
					noteGrowReadAppendCompressedFallback(len(val))
					noteGrowReadAppendCompressedFallbackDst(dst, len(val))
					if len(dst) == 0 {
						out, _, _, err := f.maybeDecodeLeafLogPayloadTo(val, nil)
						return out, err
					}
				}
				return f.appendMaybeDecodeLeafLogPayload(dst, val)
			}
			return f.appendDecodedRecordTo(ptr, verifyCRC, dst)
		}
		ridBytes := k * 8
		offsetBytes := (k + 1) * 4
		prefixLen := FrameHeaderSize + ridBytes + offsetBytes
		if int(valueLen) < prefixLen {
			return nil, ErrCorrupt
		}
		if subIndex < 0 || subIndex >= k {
			return nil, ErrCorrupt
		}

		const maxRIDOffsetsLen = (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
		var ridOffsets [maxRIDOffsetsLen]byte
		ridOffsetsLen := ridBytes + offsetBytes
		if _, err := f.readAt(ridOffsets[:ridOffsetsLen], frameOff+FrameHeaderSize); err != nil {
			return nil, err
		}

		off := ridBytes
		var offsets [MaxFrameK + 1]uint32
		prev := uint32(0)
		for i := 0; i < k+1; i++ {
			cur := binary.LittleEndian.Uint32(ridOffsets[off : off+4])
			if cur < prev {
				return nil, ErrCorrupt
			}
			offsets[i] = cur
			prev = cur
			off += 4
		}

		rawLen := offsets[k]
		if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
			return nil, ErrRecordTooLarge
		}
		if prefixLen+int(rawLen) != int(valueLen) {
			if fFlags&FrameFlagHasValuePtrSummary != 0 {
				f.mmapReadFallbackReadAt.Add(1)
				return f.appendDecodedRecordTo(ptr, verifyCRC, dst)
			}
			return nil, ErrCorrupt
		}
		valStart := offsets[subIndex]
		valEnd := offsets[subIndex+1]
		if valEnd < valStart || valEnd > rawLen {
			return nil, ErrCorrupt
		}

		// Publish prefix cache for future reads from this same grouped record.
		f.cacheMu.Lock()
		f.cacheK = k
		f.cacheFlags = fFlags
		f.cacheLen = prefixLen
		f.cacheOffs = offsets
		f.cacheStart.Store(start)
		if k > 0 {
			f.markReadCacheDirty()
		}
		f.cacheMu.Unlock()

		f.mmapReadFallbackReadAt.Add(1)
		return f.appendPayloadFromFile(dst, frameOff+int64(prefixLen)+int64(valStart), int(valEnd-valStart))
	}

	// Slow path: use existing decoder and append.
	f.mmapReadFallbackReadAt.Add(1)
	return f.appendDecodedRecordTo(ptr, verifyCRC, dst)
}

func (f *File) readAtWithDict(ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	val, _, err := f.readAtWithDictToWithWindow(ptr, verifyCRC, nil, nil)
	return val, err
}

func (f *File) readAtWithDictTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, bool, error) {
	return f.readAtWithDictToWithWindow(ptr, verifyCRC, dst, nil)
}

func (f *File) readAtWithDictToWithWindow(ptr page.ValuePtr, verifyCRC bool, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	if verifyCRC {
		f.noteRecordCRCCheckAt(ptr.Offset)
	}
	ra := f.readerAt()
	if win != nil {
		ra = win.bind(ptr.FileID, ra)
	}
	return readAtWithDictCipherToScratch(ra, ptr, verifyCRC, f.dictLookup, f.templateLookup, f.templateDefCache, f.templateDecodeOpts, f.cipher, dst, f.takeDecodeScratch, f.releaseDecodeScratch)
}

func (f *File) appendDecodedRecordTo(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	oldLen := len(dst)
	var tail []byte
	if oldLen <= cap(dst) {
		tail = dst[oldLen:cap(dst)]
	}
	val, usedDst, err := f.readAtWithDictTo(ptr, verifyCRC, tail[:0])
	if err != nil {
		return nil, err
	}
	if usedDst {
		return dst[:oldLen+len(val)], nil
	}
	noteGrowReadAppendCompressedFallback(len(val))
	noteGrowReadAppendCompressedFallbackDst(dst, len(val))
	// When the caller started with an empty destination, ReadAtWithDictTo has
	// already produced the decoded value as a standalone slice. Returning it
	// directly avoids a second allocation+copy in the compressed fallback path.
	if oldLen == 0 {
		return val, nil
	}
	dst = grow(dst, len(val))
	copy(dst[oldLen:], val)
	return dst, nil
}

func (f *File) ReadUnsafeAppend(ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, error) {
	return f.ReadAppend(ptr, verifyCRC, dst)
}

// ReadAppendBounded reads ptr into dst while enforcing maxDecodedBytes BEFORE
// decompressing non-template records or expanding template-encoded payloads.
// Returns ErrCOWReadCapacity whenever the stored record or expanded value
// exceeds maxDecodedBytes.
func (f *File) ReadAppendBounded(ptr page.ValuePtr, verifyCRC bool, dst []byte, maxDecodedBytes int64) ([]byte, error) {
	return f.ReadAppendBoundedWithScratchAdmit(ptr, verifyCRC, dst, maxDecodedBytes, nil)
}

// ReadAppendBoundedWithScratchAdmit behaves like ReadAppendBounded and, when
// admitScratch is non-nil, additionally admits the stored-record and
// decoded-frame scratch required by readAtWithDictCipherToScratch BEFORE
// acquiring decode buffers (and refunds that temporary scratch charge on return),
// keeping the selected-document maxDecodedBytes limit independent.
func (f *File) ReadAppendBoundedWithScratchAdmit(ptr page.ValuePtr, verifyCRC bool, dst []byte, maxDecodedBytes int64, admitScratch func(int64) error) ([]byte, error) {
	if maxDecodedBytes <= 0 && admitScratch == nil {
		return f.ReadAppend(ptr, verifyCRC, dst)
	}
	if f == nil || f.readerAt() == nil {
		return nil, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return nil, err
	}
	maxInt := uint64(^uint(0) >> 1)
	valLimit := maxInt
	if maxDecodedBytes > 0 {
		valLimit = uint64(maxDecodedBytes)
	}
	// Keep MaxValueBytes tied strictly to the selected-document budget while
	// bounding grouped-frame stored record and decoded frame scratch separately
	// against the format's explicit record/frame ceilings (never maxInt and never
	// rejecting a valid pointer in a large multi-record group whose selected
	// document fits).
	frameLimit := valLimit
	recordLimit := maxInt
	if page.ValuePtrIsGrouped(ptr) {
		recordLimit = uint64(page.ValuePtrGroupedMaxRecordLen)
		if limits.MaxRecordSize > 0 && uint64(limits.MaxRecordSize) < recordLimit {
			recordLimit = uint64(limits.MaxRecordSize)
		}
		if limits.MaxRecordSize > 0 {
			frameLimit = uint64(limits.MaxRecordSize)
		} else {
			frameLimit = uint64(page.ValuePtrGroupedMaxRecordLen)
		}
		if maxDecodedBytes > 0 && valLimit > frameLimit {
			frameLimit = valLimit
		}
		if frameLimit <= maxInt-HeaderSize && frameLimit+HeaderSize > recordLimit {
			recordLimit = frameLimit + HeaderSize
		}
	} else if frameLimit <= maxInt-HeaderSize {
		recordLimit = frameLimit + HeaderSize
	}
	cowLimits := COWReadLimits{
		MaxRecordBytes: recordLimit,
		MaxRawBytes:    frameLimit,
		MaxValueBytes:  valLimit,
	}
	oldLen := len(dst)
	shape, inspectErr := f.InspectCOWRecord(ptr, cowLimits)
	var scratchNeed uint64
	if inspectErr != nil {
		if errors.Is(inspectErr, ErrCOWReadCapacity) {
			return nil, ErrCOWReadCapacity
		}
		if !errors.Is(inspectErr, ErrCOWReadUnsupported) {
			return nil, inspectErr
		}
		if admitScratch != nil {
			need, fbErr := f.inspectFallbackRecordScratchBytes(ptr, verifyCRC)
			if fbErr != nil {
				return nil, fbErr
			}
			scratchNeed = need
		}
	} else if admitScratch != nil {
		need, sErr := boundedValueLogScratchNeed(
			shape.RecordBytes,
			shape.RawBytes,
			shape.Compressed,
			shape.Encrypted,
			verifyCRC,
			shape.frame.Flags&FrameFlagHasValuePtrSummary != 0,
		)
		if sErr != nil {
			return nil, sErr
		}
		scratchNeed = need
	}
	getScratch := f.takeDecodeScratch
	putScratch := f.releaseDecodeScratch
	if admitScratch != nil && scratchNeed > 0 {
		if scratchNeed > uint64(math.MaxInt64) {
			return nil, ErrCOWReadCapacity
		}
		n := int64(scratchNeed)
		if err := admitScratch(n); err != nil {
			return nil, err
		}
		defer func() { _ = admitScratch(-n) }()
		// Use exact-capacity scratch buffers when scratch admission is active
		// so pooled size-class over-allocation can never exceed the admitted charge.
		getScratch = func(minCap int) []byte {
			if minCap <= 0 {
				return nil
			}
			return make([]byte, 0, minCap)
		}
		putScratch = func([]byte) {}
	}
	// Apply tightened template decode limits on BOTH successful inspection
	// (e.g., compressed grouped template frames whose encoded payload passed
	// inspection before decompression) and ErrCOWReadUnsupported so template
	// expansion is always bounded BEFORE allocating output.
	if verifyCRC {
		f.noteRecordCRCCheckAt(ptr.Offset)
	}
	opts := f.templateDecodeOpts
	if maxDecodedBytes > 0 {
		limitInt := int(maxDecodedBytes)
		if maxDecodedBytes > int64(maxInt) {
			limitInt = int(maxInt)
		}
		if opts.MaxDecodedBytes <= 0 || limitInt < opts.MaxDecodedBytes {
			opts.MaxDecodedBytes = limitInt
		}
	}
	// When scratch admission is active and dst has no capacity, pre-size dst to
	// the selected value for uncompressed grouped reads so readAtWithDictCipherToScratch
	// copies out the selected value and releases the full grouped record buffer
	// instead of returning a sub-slice pinned to the record allocation.
	if admitScratch != nil && scratchNeed > 0 && oldLen == 0 && cap(dst) == 0 &&
		inspectErr == nil && !shape.Compressed && !shape.Encrypted &&
		shape.ValueBytes > 0 && shape.ValueBytes < shape.RecordBytes && shape.ValueBytes <= maxInt {
		dst = make([]byte, 0, int(shape.ValueBytes))
	}
	var tail []byte
	if oldLen <= cap(dst) {
		tail = dst[oldLen:cap(dst)]
	}
	val, usedDst, err := readAtWithDictCipherToScratch(f.readerAt(), ptr, verifyCRC, f.dictLookup, f.templateLookup, f.templateDefCache, opts, f.cipher, tail[:0], getScratch, putScratch)
	if err != nil {
		if errors.Is(err, templ.ErrDecodedTooLarge) {
			return nil, ErrCOWReadCapacity
		}
		return nil, err
	}
	if maxDecodedBytes > 0 && int64(len(val)) > maxDecodedBytes {
		return nil, ErrCOWReadCapacity
	}
	if usedDst {
		return dst[:oldLen+len(val)], nil
	}
	if oldLen == 0 {
		if admitScratch != nil && scratchNeed > 0 && cap(val) > len(val) {
			// Detach a sub-slice of a larger grouped record buffer before
			// returning and refunding scratch admission.
			cp := make([]byte, len(val))
			copy(cp, val)
			return cp, nil
		}
		return val, nil
	}
	dst = grow(dst, len(val))
	copy(dst[oldLen:], val)
	return dst, nil
}

// frameCipherScratchCap mirrors FrameCipher.GetScratch's power-of-2 pooling
// ceiling (up to 4 MiB, exact above 4 MiB) so encrypted frame admission bounds
// the separate decryption buffer capacity conservatively.
func frameCipherScratchCap(minCap uint64) uint64 {
	if minCap == 0 {
		return 0
	}
	const maxPooled = 4 << 20
	if minCap > maxPooled {
		return minCap
	}
	capPow2 := uint64(1)
	for capPow2 < minCap {
		capPow2 <<= 1
	}
	return capPow2
}

// boundedValueLogScratchNeed computes the conservative peak capacity of all
// simultaneously live decode scratch buffers acquired by
// readAtWithDictCipherToScratch (record buffer + decoded frame buffer with
// Zstd fast-path slack + separate FrameCipher decryption buffer when encrypted).
func boundedValueLogScratchNeed(recordBytes, rawBytes uint64, compressed, encrypted, verifyCRC, hasSummary bool) (uint64, error) {
	addCap := func(total, extra uint64) (uint64, error) {
		if extra > ^uint64(0)-total {
			return 0, ErrCOWReadCapacity
		}
		return total + extra, nil
	}
	if compressed || encrypted {
		total := recordBytes
		if compressed {
			rawCap := rawBytes
			if rawBytes <= math.MaxUint32 {
				rawCap = uint64(decodeScratchCapForRawLen(uint32(rawBytes)))
			}
			var err error
			total, err = addCap(total, rawCap)
			if err != nil {
				return 0, err
			}
		}
		if encrypted {
			// For compressed encrypted frames, FrameCipher.GetScratch holds the
			// decrypted compressed payload alongside both recordBytes and rawCap;
			// for uncompressed encrypted frames, it holds the decrypted frame.
			decryptNeed := recordBytes
			if !compressed && rawBytes > decryptNeed {
				decryptNeed = rawBytes
			}
			var err error
			total, err = addCap(total, frameCipherScratchCap(decryptNeed))
			if err != nil {
				return 0, err
			}
		}
		return total, nil
	}
	if verifyCRC || hasSummary {
		return recordBytes, nil
	}
	return 0, nil
}

// inspectFallbackRecordScratchBytes computes the exact temporary decode scratch
// readAtWithDictCipherToScratch will acquire when InspectCOWRecord returned
// ErrCOWReadUnsupported (for example, an uncompressed grouped record whose
// selected sub-record is template-encoded).
func (f *File) inspectFallbackRecordScratchBytes(ptr page.ValuePtr, verifyCRC bool) (uint64, error) {
	if ptr.Offset < 4 || ptr.Offset-4 > math.MaxInt64 {
		return 0, ErrCorrupt
	}
	ra := f.readerAt()
	if ra == nil {
		return 0, errors.New("valuelog: nil file")
	}
	start := int64(ptr.Offset) - 4
	var header [HeaderSize]byte
	if _, err := ra.ReadAt(header[:], start); err != nil {
		return 0, err
	}
	if header[4] != Version {
		return 0, ErrCorrupt
	}
	flags := header[5]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return 0, ErrRecordTooLarge
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return 0, ErrCorrupt
	}
	recordBytes := uint64(HeaderSize) + uint64(valueLen)
	if flags&recordFlagGrouped != 0 && page.ValuePtrIsGrouped(ptr) {
		if valueLen < FrameHeaderSize {
			return 0, ErrCorrupt
		}
		var fh [FrameHeaderSize]byte
		if _, err := ra.ReadAt(fh[:], start+HeaderSize); err != nil {
			return 0, err
		}
		if fh[0] != FrameVersion {
			return 0, ErrCorrupt
		}
		k := int(fh[2])
		if k <= 0 || k > MaxFrameK {
			return 0, ErrCorrupt
		}
		fFlags := fh[1]
		prefixLen := FrameHeaderSize + k*8 + (k+1)*4
		if int(valueLen) < prefixLen {
			return 0, ErrCorrupt
		}
		if fFlags&frameFlagEncoded != 0 {
			var lastOff [4]byte
			lastOffPos := start + HeaderSize + int64(FrameHeaderSize+k*8+k*4)
			if _, err := ra.ReadAt(lastOff[:], lastOffPos); err != nil {
				return 0, err
			}
			rawLen := uint64(binary.LittleEndian.Uint32(lastOff[:]))
			if limits.MaxRecordSize > 0 && rawLen > uint64(limits.MaxRecordSize) {
				return 0, ErrRecordTooLarge
			}
			return boundedValueLogScratchNeed(
				recordBytes,
				rawLen,
				fFlags&FrameFlagCompressed != 0,
				fFlags&FrameFlagEncrypted != 0,
				verifyCRC,
				fFlags&FrameFlagHasValuePtrSummary != 0,
			)
		}
		return boundedValueLogScratchNeed(
			recordBytes,
			0,
			false,
			false,
			verifyCRC,
			fFlags&FrameFlagHasValuePtrSummary != 0,
		)
	}
	if verifyCRC {
		return recordBytes, nil
	}
	return 0, nil
}

// ReadRIDUnverified reads only the record id metadata for a same-process
// command-WAL reference. It intentionally skips payload verification.
func (f *File) ReadRIDUnverified(ptr page.ValuePtr) (uint64, error) {
	if f == nil || f.readerAt() == nil {
		return 0, errors.New("valuelog: nil file")
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return 0, err
	}
	return ReadRIDAtUnverified(f.readerAt(), f.ID, ptr)
}

func (f *File) appendPayloadFromFile(dst []byte, off int64, payloadLen int) ([]byte, error) {
	oldLen := len(dst)
	noteGrowReadAppendPayload(payloadLen)
	dst = grow(dst, payloadLen)
	payload := dst[oldLen : oldLen+payloadLen]
	if _, err := f.readAt(payload, off); err != nil {
		return nil, err
	}
	if f.templateLookup == nil || !templ.IsEncodedPayload(payload) {
		return f.appendMaybeDecodeLeafLogPayload(dst[:oldLen], payload)
	}
	encoded := append([]byte(nil), payload...)
	decoded, err := appendDecodedTemplatePayload(dst[:oldLen], encoded, f.templateLookup, f.templateDefCache, f.templateDecodeOpts)
	if err != nil {
		return nil, err
	}
	return f.appendMaybeDecodeLeafLogPayload(decoded[:oldLen], decoded[oldLen:])
}

// Set is an immutable snapshot of value-log files for snapshot isolation.
type Set struct {
	releaseMu           sync.Mutex
	retentionShape      SetRetentionSizes
	retentionKnown      bool
	Files               map[uint32]*File
	RefCount            atomic.Int64
	disableReadChecksum bool
}

// SetRetentionSizes is frozen by the Set constructor while it already visits
// the selected files. The map hint may exceed FileCount when zombies are skipped.
// It describes retained metadata, excluding OS mappings and existing backend
// decode/cache buffers governed by their own owner budgets.
type SetRetentionSizes struct {
	MapHint, FileCount                              int
	Wrapper, MapEnvelope, FileWrapper, PathEnvelope uint64
}

// RetentionSizes performs no file enumeration. Manually constructed Sets have
// no reliable capacity provenance and cannot supply bounded-capture admission.
func (s *Set) RetentionSizes() (SetRetentionSizes, bool) {
	if s == nil {
		return SetRetentionSizes{}, true
	}
	return s.retentionShape, s.retentionKnown
}

func setRetentionSizes(hint int) SetRetentionSizes {
	shape := SetRetentionSizes{MapHint: hint, Wrapper: uint64(unsafe.Sizeof(Set{})), FileWrapper: uint64(unsafe.Sizeof(File{}))}
	// Go 1.26 Swiss maps use eight-slot groups. A uint32/*File slot is at
	// most two machine words, plus one control byte. Even doubling group and
	// directory capacity, allocator rounding and map/table headers fit within
	// 512 bytes per requested slot plus 512 bytes of fixed overhead. This is an
	// intentionally conservative aggregate envelope, not a map sizeof claim.
	shape.MapEnvelope = 512 * (uint64(hint) + 1)

	return shape
}

func (shape *SetRetentionSizes) addFile(f *File) {
	shape.FileCount++
	// The constructor-created path/namespace string capacities use a conservative
	// two-times-length plus 64 bytes each rounding/header envelope. Reserve
	// future retirement metadata before snapshot/batch owner publication, even
	// when no retirement pool exists yet. Sharing can only reduce this charge.
	shape.PathEnvelope += 2*uint64(len(f.Path)+len(f.stableNamespace)) + 128 + retirementParentRetentionEnvelope
}

func (s *Set) ReadChecksumEnabled() bool {
	if s == nil {
		return true
	}
	return !s.disableReadChecksum
}

func (s *Set) Read(ptr page.ValuePtr) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.Read(ptr, !s.disableReadChecksum)
}

func (s *Set) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafe(ptr, !s.disableReadChecksum)
}

func (s *Set) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, false, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeTo(ptr, !s.disableReadChecksum, dst)
}

func (s *Set) ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, false, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeToWithWindow(ptr, !s.disableReadChecksum, dst, win)
}

func (s *Set) ReadAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadAppend(ptr, !s.disableReadChecksum, dst)
}

func (s *Set) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, ok := s.Files[ptr.FileID]
	if !ok {
		return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
	}
	return f.ReadUnsafeAppend(ptr, !s.disableReadChecksum, dst)
}

// ReadUnsafeAppendBatch resolves pointers in order, reusing file lookups for
// contiguous same-file runs to reduce scan-path overhead.
func (s *Set) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	return s.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
}

// ReadUnsafeAppendBatchBounded resolves pointers in order like
// ReadUnsafeAppendBatch, stopping early after a contiguous prefix of at least
// min(len(ptrs), 2) entries once cumulative decoded output reaches
// maxDecodedBytes (when maxDecodedBytes > 0).
func (s *Set) ReadUnsafeAppendBatchBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, error) {
	if maxDecodedBytes <= 0 {
		return s.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
	}
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	if len(ptrs) >= parallelPreadMinTasks {
		if out, handled, err := s.readUnsafeAppendBatchParallelPreadBounded(ptrs, dst, maxDecodedBytes); handled {
			return out, err
		}
	}
	return s.readUnsafeAppendBatchInOrderWithWindowBounded(ptrs, dst, nil, maxDecodedBytes)
}

// ReadUnsafeAppendBatchWithWindow resolves pointers in order like
// ReadUnsafeAppendBatch and optionally uses a caller-owned ReadAheadWindow on
// unmapped ReadAt paths to coalesce sequential reads across grouped frames and
// singleton records.
func (s *Set) ReadUnsafeAppendBatchWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *ReadAheadWindow) ([][]byte, error) {
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	if win == nil && len(ptrs) >= parallelPreadMinTasks {
		if out, handled, err := s.readUnsafeAppendBatchParallelPread(ptrs, dst); handled {
			return out, err
		}
	}
	if len(ptrs) > 2 {
		monotonic := true
		sameFileNonIncreasing := true
		hasGrouped := page.ValuePtrIsGrouped(ptrs[0])
		prev := ptrs[0]
		for i := 1; i < len(ptrs); i++ {
			cur := ptrs[i]
			if page.ValuePtrIsGrouped(cur) {
				hasGrouped = true
			}
			if cur.FileID < prev.FileID || (cur.FileID == prev.FileID && cur.Offset < prev.Offset) {
				monotonic = false
			}
			if cur.FileID != prev.FileID || cur.Offset > prev.Offset {
				sameFileNonIncreasing = false
			}
			prev = cur
		}
		if !monotonic && !sameFileNonIncreasing && (hasGrouped || win != nil) {
			if out, err := s.readUnsafeAppendBatchReorderedWithWindow(ptrs, dst, win); err == nil {
				return out, nil
			}
			// Reordered fast path failed (missing file or read/checksum error):
			// readUnsafeAppendBatchReorderedWithWindow already left win intact
			// on preflight failure and rolled back only speculative refills on
			// read failure, so fall back to caller-order reads to preserve exact
			// first-error semantics and any pre-existing warm window slots.
			for i := range dst {
				dst[i] = dst[i][:0]
			}
			return s.readUnsafeAppendBatchInOrderWithWindow(ptrs, dst, win)
		}
	}
	return s.readUnsafeAppendBatchInOrderWithWindow(ptrs, dst, win)
}

const (
	parallelPreadMinTasks   = 4
	parallelPreadMaxWorkers = 8
	// Cap per-task stored record length on the parallel pread path so at most
	// parallelPreadMaxWorkers * parallelPreadMaxTaskHintBytes (2 MiB) of raw
	// payload scratch can be live concurrently across workers. Tasks with
	// omitted (0) or larger hints fall back to the serial path.
	parallelPreadMaxTaskHintBytes = 256 << 10
)

// largeEncodedFrameDecodeMu serializes full-frame decompression scratch
// allocation for highly compressed frames whose decoded rawLen exceeds
// parallelPreadMaxTaskHintBytes (256 KiB), preventing parallel pread workers
// from simultaneously holding multiple multi-MiB decode scratch buffers.
var largeEncodedFrameDecodeMu sync.Mutex

type parallelPreadTask struct {
	file       *File
	orderStart int
	orderEnd   int
	minOrigIdx int
	unmapped   bool
}

type dstBackingRange struct {
	start uintptr
	end   uintptr
}

func (f *File) isUnmappedColdPread(ptr page.ValuePtr) bool {
	if f == nil || f.readerAt() == nil || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return false
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	if f.skipMmapForReopenedColdOffset(start) {
		return true
	}
	if f.usesPersistentMmap() && f.reopenedColdPrefixBytes() > 0 {
		// Newly appended offsets beyond a resumed segment's cold prefix must
		// stay eligible for CurrentWritableMmap remap rather than pread-only.
		return false
	}
	data, _ := f.mmapData.Load().([]byte)
	if len(data) > 0 {
		return false
	}
	if f.File != nil && !f.usesPersistentMmap() {
		countCap, _ := f.sealedLazyMmapBudgetSnapshot()
		if countCap > 0 {
			// Sealed segments with an explicit non-zero mmap budget remain eligible
			// for lazy mmap admission on the normal read path.
			return false
		}
	}
	return true
}

func dstSlicesDisjoint(dst [][]byte) bool {
	var (
		prevEnd    uintptr
		hasPrev    bool
		ascending  = true
		nonZeroCap = 0
	)
	for i := range dst {
		c := cap(dst[i])
		if c == 0 {
			continue
		}
		nonZeroCap++
		full := dst[i][:c]
		start := uintptr(unsafe.Pointer(&full[0]))
		end := start + uintptr(c)
		if end < start {
			return false
		}
		if hasPrev && start < prevEnd {
			ascending = false
		}
		prevEnd = end
		hasPrev = true
	}
	if nonZeroCap <= 1 || ascending {
		return true
	}
	var stackBuf [64]dstBackingRange
	var ranges []dstBackingRange
	if nonZeroCap <= len(stackBuf) {
		ranges = stackBuf[:0]
	} else {
		ranges = make([]dstBackingRange, 0, nonZeroCap)
	}
	for i := range dst {
		c := cap(dst[i])
		if c == 0 {
			continue
		}
		full := dst[i][:c]
		start := uintptr(unsafe.Pointer(&full[0]))
		ranges = append(ranges, dstBackingRange{start: start, end: start + uintptr(c)})
	}
	slices.SortFunc(ranges, func(a, b dstBackingRange) int {
		if a.start < b.start {
			return -1
		}
		if a.start > b.start {
			return 1
		}
		if a.end < b.end {
			return -1
		}
		if a.end > b.end {
			return 1
		}
		return 0
	})
	for i := 1; i < len(ranges); i++ {
		if ranges[i].start < ranges[i-1].end {
			return false
		}
	}
	return true
}

func (s *Set) readUnsafeAppendBatchParallelPread(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, bool, error) {
	return s.readUnsafeAppendBatchParallelPreadBounded(ptrs, dst, 0)
}

func (s *Set) readUnsafeAppendBatchParallelPreadBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, bool, error) {
	// Zero-allocation precheck so warm/mmapped paths pay no sorting or
	// goroutine overhead. Also require bounded non-zero stored-length hints on
	// unmapped tasks so concurrent worker scratch stays bounded by bytes.
	var (
		unmappedCount int
		lastFileID    uint32
		lastFile      *File
	)
	for i, ptr := range ptrs {
		if i == 0 || ptr.FileID != lastFileID {
			f, ok := s.Files[ptr.FileID]
			if !ok {
				return nil, false, nil
			}
			lastFileID = ptr.FileID
			lastFile = f
		}
		if lastFile.isUnmappedColdPread(ptr) {
			hint := page.ValuePtrRecordLength(ptr)
			if hint == 0 || hint > parallelPreadMaxTaskHintBytes {
				return nil, false, nil
			}
			unmappedCount++
		}
	}
	if unmappedCount < parallelPreadMinTasks {
		return nil, false, nil
	}
	if !dstSlicesDisjoint(dst) {
		return nil, false, nil
	}

	var orderStack [64]int
	var order []int
	if len(ptrs) <= len(orderStack) {
		order = orderStack[:len(ptrs)]
	} else {
		order = make([]int, len(ptrs))
	}
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		pa, pb := ptrs[a], ptrs[b]
		if pa.FileID != pb.FileID {
			if pa.FileID < pb.FileID {
				return -1
			}
			return 1
		}
		if pa.Offset != pb.Offset {
			if pa.Offset < pb.Offset {
				return -1
			}
			return 1
		}
		ga, gb := page.ValuePtrIsGrouped(pa), page.ValuePtrIsGrouped(pb)
		if ga != gb {
			if ga {
				return -1
			}
			return 1
		}
		if ga {
			la, lb := page.ValuePtrRecordLength(pa), page.ValuePtrRecordLength(pb)
			if la != lb {
				if la < lb {
					return -1
				}
				return 1
			}
			sa, sb := page.ValuePtrSubIndex(pa), page.ValuePtrSubIndex(pb)
			if sa != sb {
				if sa < sb {
					return -1
				}
				return 1
			}
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})

	var tasksStack [64]parallelPreadTask
	var tasks []parallelPreadTask
	if len(ptrs) <= len(tasksStack) {
		tasks = tasksStack[:0]
	} else {
		tasks = make([]parallelPreadTask, 0, len(ptrs))
	}

	var (
		distinctUnmapped int
		curFileID        uint32
		curFile          *File
	)
	for k := 0; k < len(order); {
		origIdx := order[k]
		ptr := ptrs[origIdx]
		if k == 0 || ptr.FileID != curFileID {
			curFileID = ptr.FileID
			curFile = s.Files[curFileID]
		}
		runEnd := k + 1
		minIdx := origIdx
		if ptr.Offset >= valueLogRecordCRCPrefixBytes && page.ValuePtrIsGrouped(ptr) {
			recLen := page.ValuePtrRecordLength(ptr)
			prevOrig := origIdx
			for runEnd < len(order) {
				nextOrig := order[runEnd]
				nextPtr := ptrs[nextOrig]
				if nextPtr.FileID != ptr.FileID || nextPtr.Offset != ptr.Offset || !page.ValuePtrIsGrouped(nextPtr) || page.ValuePtrRecordLength(nextPtr) != recLen {
					break
				}
				if maxDecodedBytes > 0 && nextOrig != prevOrig+1 && nextOrig != prevOrig-1 {
					break
				}
				if nextOrig < minIdx {
					minIdx = nextOrig
				}
				prevOrig = nextOrig
				runEnd++
			}
		}
		unmapped := curFile.isUnmappedColdPread(ptr)
		if unmapped {
			distinctUnmapped++
		}
		tasks = append(tasks, parallelPreadTask{
			file:       curFile,
			orderStart: k,
			orderEnd:   runEnd,
			minOrigIdx: minIdx,
			unmapped:   unmapped,
		})
		k = runEnd
	}
	if distinctUnmapped < parallelPreadMinTasks {
		return nil, false, nil
	}

	out, err := s.executeParallelPreadTasks(ptrs, dst, order, tasks, maxDecodedBytes)
	return out, true, err
}

func (s *Set) executeParallelPreadTasks(ptrs []page.ValuePtr, dst [][]byte, order []int, tasks []parallelPreadTask, maxDecodedBytes int) ([][]byte, error) {
	numTasks := len(tasks)
	verifyCRC := !s.disableReadChecksum
	taskErrs := make([]error, numTasks)
	var (
		slotDone       []bool
		completedBytes atomic.Int64
	)
	if maxDecodedBytes > 0 {
		slotDone = make([]bool, len(ptrs))
	}

	runTask := func(t parallelPreadTask) (int64, error) {
		runCount := t.orderEnd - t.orderStart
		var actual int64
		if runCount == 1 {
			origIdx := order[t.orderStart]
			ptr := ptrs[origIdx]
			var (
				val []byte
				err error
			)
			if t.unmapped {
				if err = t.file.ensureCurrentWritableReadableFor(ptr); err != nil {
					return 0, err
				}
				val, err = t.file.readAppendFromFile(ptr, verifyCRC, dst[origIdx][:0])
			} else {
				val, err = t.file.ReadUnsafeAppend(ptr, verifyCRC, dst[origIdx][:0])
			}
			if err != nil {
				return 0, err
			}
			actual = int64(len(val))
			if maxDecodedBytes > 0 {
				if origIdx >= 2 && (completedBytes.Load()+actual > int64(maxDecodedBytes)) {
					// Discard speculative oversized singleton output immediately
					// instead of retaining it in dst while sibling workers finish.
					dst[origIdx] = nil
					return actual, nil
				}
				dst[origIdx] = val
				slotDone[origIdx] = true
				return actual, nil
			}
			dst[origIdx] = val
			return actual, nil
		}

		var runIdxStack [32]int
		var runPtrStack [32]page.ValuePtr
		var runDstStack [32][]byte
		var runIdx []int
		var runPtrs []page.ValuePtr
		var runDst [][]byte
		if runCount <= len(runPtrStack) {
			runIdx = runIdxStack[:runCount]
			runPtrs = runPtrStack[:runCount]
			runDst = runDstStack[:runCount]
		} else {
			runIdx = make([]int, runCount)
			runPtrs = make([]page.ValuePtr, runCount)
			runDst = make([][]byte, runCount)
		}
		for j := 0; j < runCount; j++ {
			runIdx[j] = order[t.orderStart+j]
		}
		var budget *groupedBatchBudget
		if maxDecodedBytes > 0 {
			slices.Sort(runIdx)
			curCompleted := completedBytes.Load()
			if curCompleted > int64(maxDecodedBytes) {
				curCompleted = int64(maxDecodedBytes)
			}
			budget = &groupedBatchBudget{
				baseIdx:         runIdx[0],
				decodedBytes:    int(curCompleted),
				maxDecodedBytes: maxDecodedBytes,
			}
		}
		for j := 0; j < runCount; j++ {
			idx := runIdx[j]
			runPtrs[j] = ptrs[idx]
			runDst[j] = dst[idx][:0]
		}
		commitRun := func() int64 {
			written := runCount
			if budget != nil && budget.stopped {
				written = budget.written
			}
			var runBytes int64
			curCompleted := completedBytes.Load()
			for j := 0; j < written; j++ {
				idx := runIdx[j]
				valBytes := int64(len(runDst[j]))
				if maxDecodedBytes > 0 && idx >= 2 && curCompleted+runBytes+valBytes > int64(maxDecodedBytes) {
					for k := j; k < written; k++ {
						dst[runIdx[k]] = nil
					}
					runBytes += valBytes
					break
				}
				dst[idx] = runDst[j]
				runBytes += valBytes
				if maxDecodedBytes > 0 {
					slotDone[idx] = true
				}
			}
			if budget != nil && budget.stopped && runBytes < int64(maxDecodedBytes) {
				runBytes = int64(maxDecodedBytes)
			}
			return runBytes
		}
		if t.unmapped {
			if ok, err := t.file.readUnsafeAppendGroupedRecordBatchSinglePreadBounded(runPtrs, verifyCRC, runDst, budget); err != nil {
				return 0, err
			} else if ok {
				return commitRun(), nil
			}
			if err := t.file.ensureCurrentWritableReadableFor(runPtrs[0]); err != nil {
				return 0, err
			}
			t.file.mmapReadFallbackReadAt.Add(1)
			if err := t.file.readAtAppendGroupedRecordBatchWithWindowBounded(runPtrs, verifyCRC, runDst, nil, budget); err != nil {
				return 0, err
			}
			return commitRun(), nil
		}
		if ok, err := t.file.readUnsafeAppendGroupedRecordBatchWithWindowBounded(runPtrs, verifyCRC, runDst, nil, budget); err != nil {
			return 0, err
		} else if ok {
			return commitRun(), nil
		}
		for j := 0; j < runCount; j++ {
			if budget != nil && budget.baseIdx+j >= 2 && budget.decodedBytes >= budget.maxDecodedBytes {
				budget.written = j
				budget.stopped = true
				break
			}
			idx := runIdx[j]
			val, err := t.file.ReadUnsafeAppend(ptrs[idx], verifyCRC, dst[idx][:0])
			if err != nil {
				return 0, err
			}
			if budget != nil && budget.baseIdx+j >= 2 && budget.decodedBytes+len(val) > budget.maxDecodedBytes {
				budget.written = j
				budget.stopped = true
				break
			}
			runDst[j] = val
			if budget != nil {
				budget.decodedBytes += len(val)
				budget.written = j + 1
			}
		}
		return commitRun(), nil
	}

	workers := numTasks
	if workers > parallelPreadMaxWorkers {
		workers = parallelPreadMaxWorkers
	}
	if maxDecodedBytes > 0 {
		// Dispatch tasks in ascending caller-order prefix (minOrigIdx) so the
		// decoded-byte budget is spent on the contiguous scan prefix rather
		// than on higher-index suffix entries when offsets are descending.
		slices.SortFunc(tasks, func(a, b parallelPreadTask) int {
			if a.minOrigIdx < b.minOrigIdx {
				return -1
			}
			if a.minOrigIdx > b.minOrigIdx {
				return 1
			}
			return 0
		})
	}
	var (
		nextTask         atomic.Int32
		minReservePerJob = int64(maxDecodedBytes / parallelPreadMaxWorkers)
		budgetMu         sync.Mutex
		budgetCond       = sync.NewCond(&budgetMu)
		nextBoundedIdx   int
		inFlightCount    int
		inFlightReserved int64
	)
	if maxDecodedBytes > 0 && minReservePerJob < 1 {
		minReservePerJob = 1
	}
	taskReserveBytes := func(t parallelPreadTask) int64 {
		var hintSum int64
		for j := t.orderStart; j < t.orderEnd; j++ {
			hintSum += int64(page.ValuePtrRecordLength(ptrs[order[j]]))
		}
		if hintSum < minReservePerJob {
			return minReservePerJob
		}
		return hintSum
	}
	claimTask := func() (int, int64, bool) {
		if maxDecodedBytes <= 0 {
			tIdx := int(nextTask.Add(1) - 1)
			if tIdx >= numTasks {
				return 0, 0, false
			}
			return tIdx, 0, true
		}
		budgetMu.Lock()
		defer budgetMu.Unlock()
		for {
			curCompleted := completedBytes.Load()
			if nextBoundedIdx >= numTasks || curCompleted >= int64(maxDecodedBytes) {
				return 0, 0, false
			}
			t := tasks[nextBoundedIdx]
			reserved := taskReserveBytes(t)
			if t.minOrigIdx < 2 || inFlightCount == 0 || curCompleted+inFlightReserved+reserved <= int64(maxDecodedBytes) {
				tIdx := nextBoundedIdx
				nextBoundedIdx++
				inFlightCount++
				inFlightReserved += reserved
				return tIdx, reserved, true
			}
			budgetCond.Wait()
		}
	}
	runWorker := func() {
		for {
			tIdx, reserved, ok := claimTask()
			if !ok {
				return
			}
			t := tasks[tIdx]
			actual, err := runTask(t)
			taskErrs[tIdx] = err
			if maxDecodedBytes > 0 {
				budgetMu.Lock()
				inFlightCount--
				inFlightReserved -= reserved
				if err == nil && actual > 0 {
					completedBytes.Add(actual)
				}
				budgetCond.Broadcast()
				budgetMu.Unlock()
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 1; w < workers; w++ {
		go func() {
			defer wg.Done()
			runWorker()
		}()
	}
	runWorker()
	wg.Wait()

	// Preserve recorded singleton errors (whose exact caller index is already
	// known) rather than discarding them on retry. For failed coalesced
	// multi-pointer grouped tasks that could have an earlier failing caller
	// index than bestErrIdx, replay their members in ascending original caller
	// order (not sub-index order), and preserve the recorded frame error at
	// t.minOrigIdx if replay succeeds transiently.
	var (
		bestErr    error
		bestErrIdx = math.MaxInt
	)
	for i, err := range taskErrs {
		if err == nil {
			continue
		}
		t := tasks[i]
		if t.orderEnd-t.orderStart == 1 {
			origIdx := order[t.orderStart]
			if origIdx < bestErrIdx {
				bestErrIdx = origIdx
				bestErr = err
			}
		}
	}
	var replayIdxStack [32]int
	for i, err := range taskErrs {
		if err == nil {
			continue
		}
		t := tasks[i]
		if t.orderEnd-t.orderStart <= 1 || t.minOrigIdx >= bestErrIdx {
			continue
		}
		runCount := t.orderEnd - t.orderStart
		var members []int
		if runCount <= len(replayIdxStack) {
			members = replayIdxStack[:0]
		} else {
			members = make([]int, 0, runCount)
		}
		for j := t.orderStart; j < t.orderEnd; j++ {
			members = append(members, order[j])
		}
		slices.Sort(members)
		replayedErr := false
		for _, origIdx := range members {
			val, singleErr := t.file.ReadUnsafeAppend(ptrs[origIdx], verifyCRC, dst[origIdx][:0])
			if singleErr != nil {
				if origIdx < bestErrIdx {
					bestErrIdx = origIdx
					bestErr = singleErr
				}
				replayedErr = true
				break
			}
			if maxDecodedBytes > 0 {
				dst[origIdx] = val
				slotDone[origIdx] = true
			}
		}
		if !replayedErr && t.minOrigIdx < bestErrIdx {
			// Task failed during the parallel pass (e.g. transient frame read
			// error) and every member succeeded on per-pointer replay; preserve
			// the recorded failure at the group's earliest caller index.
			bestErrIdx = t.minOrigIdx
			bestErr = err
		}
	}

	if maxDecodedBytes > 0 {
		// Ensure the returned contiguous prefix contains at least min(len(ptrs), 2)
		// entries (or surfaces any earlier error) and retains <= maxDecodedBytes
		// beyond the 2-entry baseline.
		minPrefix := 2
		if len(ptrs) < minPrefix {
			minPrefix = len(ptrs)
		}
		var (
			prefixLen int
			keptBytes int
		)
		for prefixLen < len(ptrs) {
			if prefixLen >= minPrefix && keptBytes >= maxDecodedBytes {
				break
			}
			if bestErr != nil && prefixLen >= bestErrIdx {
				return nil, bestErr
			}
			if !slotDone[prefixLen] {
				if prefixLen >= minPrefix {
					break
				}
				f, ok := s.Files[ptrs[prefixLen].FileID]
				if !ok {
					return nil, &fileNotFoundError{id: ptrs[prefixLen].FileID, inSnapshot: true}
				}
				val, err := f.ReadUnsafeAppend(ptrs[prefixLen], verifyCRC, dst[prefixLen][:0])
				if err != nil {
					return nil, err
				}
				dst[prefixLen] = val
				slotDone[prefixLen] = true
			}
			valLen := len(dst[prefixLen])
			if prefixLen >= minPrefix && keptBytes+valLen > maxDecodedBytes {
				break
			}
			keptBytes += valLen
			prefixLen++
		}
		if bestErr != nil && bestErrIdx < prefixLen {
			return nil, bestErr
		}
		for i := prefixLen; i < len(dst); i++ {
			dst[i] = nil
		}
		return dst[:prefixLen], nil
	}

	if bestErr != nil {
		return nil, bestErr
	}
	return dst, nil
}

func (f *File) readUnsafeAppendGroupedRecordBatchSinglePread(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte) (bool, error) {
	return f.readUnsafeAppendGroupedRecordBatchSinglePreadBounded(ptrs, verifyCRC, dst, nil)
}

func (f *File) readUnsafeAppendGroupedRecordBatchSinglePreadBounded(ptrs []page.ValuePtr, verifyCRC bool, dst [][]byte, budget *groupedBatchBudget) (bool, error) {
	if f == nil || f.readerAt() == nil || len(ptrs) < 2 {
		return false, nil
	}
	first := ptrs[0]
	if first.Offset < valueLogRecordCRCPrefixBytes || !page.ValuePtrIsGrouped(first) {
		return false, nil
	}
	start := int64(first.Offset - valueLogRecordCRCPrefixBytes)
	if !f.skipMmapForReopenedColdOffset(start) {
		if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
			return false, nil
		}
		if f.usesPersistentMmap() && f.reopenedColdPrefixBytes() > 0 {
			return false, nil
		}
	}
	hint := page.ValuePtrRecordLength(first)
	if hint <= uint32(headerWithoutCRC) {
		return false, nil
	}
	hintValueLen := hint - uint32(headerWithoutCRC)
	if recordSizeExceedsMax(hintValueLen) || (!verifyCRC && hint > maxUnverifiedGroupedSinglePreadBytes) {
		return false, nil
	}
	for _, ptr := range ptrs[1:] {
		if ptr.FileID != first.FileID || ptr.Offset != first.Offset || !page.ValuePtrIsGrouped(ptr) || page.ValuePtrRecordLength(ptr) != hint {
			return false, nil
		}
	}
	if err := f.ensureCurrentWritableReadableFor(first); err != nil {
		return true, err
	}
	totalLen := HeaderSize + int(hintValueLen)
	recPoolPtr, rec := getPreadScratch(totalLen)
	if _, err := f.readAt(rec, start); err != nil {
		putPreadScratch(recPoolPtr, rec)
		return false, nil
	}
	defer putPreadScratch(recPoolPtr, rec)
	header := rec[:HeaderSize]
	if header[4] != Version || header[5]&recordFlagGrouped == 0 {
		return true, ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return true, ErrRecordTooLarge
	}
	if uint32(headerWithoutCRC)+valueLen != hint {
		return true, ErrCorrupt
	}
	f.mmapReadFallbackReadAt.Add(1)
	return true, f.appendGroupedRecordBatchFromRecordBounded(header, rec[HeaderSize:], ptrs, verifyCRC, dst, budget)
}

func (s *Set) readUnsafeAppendBatchInOrderWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *ReadAheadWindow) ([][]byte, error) {
	return s.readUnsafeAppendBatchInOrderWithWindowBounded(ptrs, dst, win, 0)
}

func (s *Set) readUnsafeAppendBatchInOrderWithWindowBounded(ptrs []page.ValuePtr, dst [][]byte, win *ReadAheadWindow, maxDecodedBytes int) ([][]byte, error) {
	var (
		fileID       uint32
		f            *File
		verifyCRC    = !s.disableReadChecksum
		decodedBytes int
	)
	for i := 0; i < len(ptrs); {
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes >= maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		ptr := ptrs[i]
		if i == 0 || ptr.FileID != fileID {
			next, ok := s.Files[ptr.FileID]
			if !ok {
				return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
			}
			fileID = ptr.FileID
			f = next
		}
		runEnd := groupedRecordBatchRun(ptrs, i)
		if runEnd-i > 1 {
			var budget *groupedBatchBudget
			if maxDecodedBytes > 0 {
				budget = &groupedBatchBudget{
					baseIdx:         i,
					decodedBytes:    decodedBytes,
					maxDecodedBytes: maxDecodedBytes,
				}
			}
			handled := false
			var groupErr error
			if win == nil {
				var ok bool
				if ok, groupErr = f.readUnsafeAppendGroupedRecordBatchSinglePreadBounded(ptrs[i:runEnd], verifyCRC, dst[i:runEnd], budget); groupErr == nil && ok {
					handled = true
				}
			}
			if !handled && groupErr == nil {
				var ok bool
				if ok, groupErr = f.readUnsafeAppendGroupedRecordBatchWithWindowBounded(ptrs[i:runEnd], verifyCRC, dst[i:runEnd], win, budget); groupErr == nil && ok {
					handled = true
				}
			}
			if groupErr != nil {
				return nil, groupErr
			}
			if handled {
				if budget != nil {
					decodedBytes = budget.decodedBytes
					if budget.stopped {
						stopIdx := i + budget.written
						for k := stopIdx; k < len(dst); k++ {
							dst[k] = nil
						}
						return dst[:stopIdx], nil
					}
				}
				i = runEnd
				continue
			}
		}
		if win != nil {
			val, usedDst, err := f.ReadUnsafeToWithWindow(ptr, verifyCRC, dst[i][:0], win)
			if err != nil {
				return nil, err
			}
			if usedDst {
				dst[i] = val
			} else {
				dst[i] = append(dst[i][:0], val...)
			}
		} else {
			var err error
			dst[i], err = f.ReadUnsafeAppend(ptr, verifyCRC, dst[i][:0])
			if err != nil {
				return nil, err
			}
		}
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes+len(dst[i]) > maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		decodedBytes += len(dst[i])
		i++
	}
	return dst, nil
}

// readUnsafeAppendBatchReorderedWithWindow sorts a lightweight index
// permutation by (FileID, Offset, RecordLength, SubIndex) so interleaved
// pointers referencing the same grouped value-log frame are decoded in a single
// grouped batch read and ReadAheadWindow sees ascending offsets, while still
// populating dst in the caller's original pointer order.
func (s *Set) readUnsafeAppendBatchReorderedWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *ReadAheadWindow) ([][]byte, error) {
	// Validate file membership in original index order BEFORE touching win so
	// missing-file preflight failures leave any warm caller window intact.
	var lastCheckedFile uint32
	for i, ptr := range ptrs {
		if i == 0 || ptr.FileID != lastCheckedFile {
			if _, ok := s.Files[ptr.FileID]; !ok {
				return nil, &fileNotFoundError{id: ptr.FileID, inSnapshot: true}
			}
			lastCheckedFile = ptr.FileID
		}
	}

	var reorderedErr error
	if win != nil {
		win.beginSpeculative()
		defer func() {
			if reorderedErr != nil {
				win.rollbackSpeculative()
			} else {
				win.commitSpeculative()
			}
		}()
	}

	var orderStack [64]int
	var order []int
	if len(ptrs) <= len(orderStack) {
		order = orderStack[:len(ptrs)]
	} else {
		order = make([]int, len(ptrs))
	}
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		pa, pb := ptrs[a], ptrs[b]
		if pa.FileID != pb.FileID {
			if pa.FileID < pb.FileID {
				return -1
			}
			return 1
		}
		if pa.Offset != pb.Offset {
			if pa.Offset < pb.Offset {
				return -1
			}
			return 1
		}
		ga, gb := page.ValuePtrIsGrouped(pa), page.ValuePtrIsGrouped(pb)
		if ga != gb {
			if ga {
				return -1
			}
			return 1
		}
		if ga {
			la, lb := page.ValuePtrRecordLength(pa), page.ValuePtrRecordLength(pb)
			if la != lb {
				if la < lb {
					return -1
				}
				return 1
			}
			sa, sb := page.ValuePtrSubIndex(pa), page.ValuePtrSubIndex(pb)
			if sa != sb {
				if sa < sb {
					return -1
				}
				return 1
			}
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})

	var (
		fileID      uint32
		f           *File
		verifyCRC   = !s.disableReadChecksum
		runPtrStack [32]page.ValuePtr
		runDstStack [32][]byte
		runPtrBuf   []page.ValuePtr
		runDstBuf   [][]byte
	)
	for k := 0; k < len(order); {
		origIdx := order[k]
		ptr := ptrs[origIdx]
		if k == 0 || ptr.FileID != fileID {
			fileID = ptr.FileID
			f = s.Files[fileID]
		}
		if ptr.Offset >= valueLogRecordCRCPrefixBytes && page.ValuePtrIsGrouped(ptr) {
			recLen := page.ValuePtrRecordLength(ptr)
			runEnd := k + 1
			for runEnd < len(order) {
				nextPtr := ptrs[order[runEnd]]
				if nextPtr.FileID != ptr.FileID || nextPtr.Offset != ptr.Offset || !page.ValuePtrIsGrouped(nextPtr) || page.ValuePtrRecordLength(nextPtr) != recLen {
					break
				}
				runEnd++
			}
			runCount := runEnd - k
			if runCount > 1 {
				var runPtrs []page.ValuePtr
				var runDst [][]byte
				if runCount <= len(runPtrStack) {
					runPtrs = runPtrStack[:runCount]
					runDst = runDstStack[:runCount]
				} else {
					if cap(runPtrBuf) < runCount {
						runPtrBuf = make([]page.ValuePtr, runCount)
					}
					if cap(runDstBuf) < runCount {
						runDstBuf = make([][]byte, runCount)
					}
					runPtrs = runPtrBuf[:runCount]
					runDst = runDstBuf[:runCount]
				}
				for j := 0; j < runCount; j++ {
					idx := order[k+j]
					runPtrs[j] = ptrs[idx]
					runDst[j] = dst[idx][:0]
				}
				if win == nil {
					if ok, err := f.readUnsafeAppendGroupedRecordBatchSinglePread(runPtrs, verifyCRC, runDst); err != nil {
						reorderedErr = err
						return nil, err
					} else if ok {
						for j := 0; j < runCount; j++ {
							dst[order[k+j]] = runDst[j]
						}
						k = runEnd
						continue
					}
				}
				ok, err := f.readUnsafeAppendGroupedRecordBatchWithWindow(runPtrs, verifyCRC, runDst, win)
				if err != nil {
					reorderedErr = err
					return nil, err
				}
				if ok {
					for j := 0; j < runCount; j++ {
						dst[order[k+j]] = runDst[j]
					}
					k = runEnd
					continue
				}
			}
		}
		if win != nil {
			val, usedDst, err := f.ReadUnsafeToWithWindow(ptr, verifyCRC, dst[origIdx][:0], win)
			if err != nil {
				reorderedErr = err
				return nil, err
			}
			if usedDst {
				dst[origIdx] = val
			} else {
				dst[origIdx] = append(dst[origIdx][:0], val...)
			}
		} else {
			var err error
			dst[origIdx], err = f.ReadUnsafeAppend(ptr, verifyCRC, dst[origIdx][:0])
			if err != nil {
				reorderedErr = err
				return nil, err
			}
		}
		k++
	}
	return dst, nil
}

type Manager struct {
	dir           string
	extraScanDirs []string

	mu    sync.RWMutex
	files map[uint32]*File
	// retryWaitHook is an internal deterministic lifecycle-test barrier.
	retryWaitHook func()
	// Test-only cold admission barrier; set before operations and never changed
	// while an admission is active. It runs outside mu and cleanup locks.
	directDeleteAdmissionHook func()
	// Retry and synchronous deletion admission share mu and this join with Close.
	// Channels are lazy so
	// ordinary reads and writes acquire no extra allocation or routing cost.
	retryStop        chan struct{}
	retryWorkers     sync.WaitGroup
	closing          bool
	closingAtomic    atomic.Bool
	closeDone        chan struct{}
	closeErr         error
	closeRunning     bool
	closeReceipt     ManagerCleanupFailure
	failedFiles      *File
	producerMetadata *retainedalloc.Owner
	producerCharge   uint64
	_                [64]byte
	wrapperBorrows   atomic.Int64 // original Snapshot containing aliases
	_                [56]byte
	fileAliases      atomic.Int64 // original File.manager containing aliases
	// currentWritableByLane tracks segments that may still grow and therefore are
	// allowed to remap aggressively for zero-copy unsafe views. Most lanes have a
	// single current writer keyed by lane id; lanes listed in
	// multiCurrentWritableLanes are keyed by file id so independent physical
	// writers that share an encoded lane can remain current simultaneously.
	currentWritableByLane     map[uint32]uint32
	multiCurrentWritableLanes map[uint32]bool
	reservedRewriteLanes      [256]bool
	hiddenUnpublished         *unpublishedSegmentSet
	hiddenUnpublishedShared   bool

	refreshScans atomic.Uint64

	disableReadChecksum              bool
	dictLookup                       DictLookup
	cipher                           *crypto.FrameCipher
	templateLookup                   TemplateLookup
	templateDecodeOpts               templ.DecodeOptions
	templateDefCache                 *templateDefCache
	groupedFrameCacheEntries         int
	groupedFrameCacheMaxRaw          int
	groupedFrameCacheMaxBytes        int64
	groupedFrameCacheBudget          *groupedFrameCacheBudget
	groupedFrameEvictCursor          atomic.Uint64
	groupedFramePeersMu              sync.RWMutex
	groupedFramePeers                []*Manager
	groupedFrameBudgetOwner          *Manager
	readHandles                      *sharedReadFilePool
	currentWritableMmap              atomic.Bool
	currentWritableLeafReserveBytes  atomic.Int64
	currentWritableValueReserveBytes atomic.Int64
	skipCurrentLeafMmapCache         atomic.Bool
	currentWritableReadBarrier       atomic.Value
	stableResourcePins               *rootpublication.IdentityPinRegistry
	retiredCount                     int                   // tracked zombies; protected by mu
	retirementParents                *retirementParentPool // lazy cold ownership, protected by mu
	recoveredStableDeleteDirs        map[string]bool
	stableDeleteRecoveryEnabled      bool
	deferredDeletionSync             func(dir string, resource durabilitycut.Resource) error
	onSegmentRetiredMu               sync.Mutex
	onSegmentRetired                 func(fileID uint32)
	onRetiredBorrowReleased          func(fileID uint32)

	// Sealed lazy-mmap eviction cooldown and pacing state (keeps valuelog.File
	// at its exact 3128B layout and adds only one atomic load on un-evicted
	// managers). Lock order: m.mu -> remapMu -> sealedMmapEvictMu.
	sealedMmapEvictCooldownEnabled atomic.Bool
	sealedMmapEvictMu              sync.RWMutex
	sealedMmapEvictCooldowns       map[uint32]sealedMmapEvictCooldownEntry
	sealedMmapOverflowRetry        [2]sealedMmapOverflowDeadline // [0]=value, [1]=leaf; guarded by sealedMmapEvictMu
	sealedMmapEvictBucket          [2]sealedMmapEvictRateBucket  // [0]=value, [1]=leaf
	sealedMmapPendingReserve       [2]sealedMmapPendingReserve   // [0]=value, [1]=leaf; protected by m.mu
	sealedMmapResidency            [2]sealedMmapResidencyClass   // [0]=value, [1]=leaf; protected by m.mu
	sealedMmapResidencyDirty       [2]atomic.Bool                // set when a mapped sealed file's verified/file size grows off m.mu
	sealedMmapClassEpoch           [2]atomic.Uint64              // bumped when a mapped sealed segment detaches
	sealedMmapNow                  func() time.Time              // test-only clock hook; nil uses time.Now
	sealedMmapEvictions            atomic.Uint64
	sealedMmapMadviseCalls         atomic.Uint64
	sealedMmapCooldownSkips        atomic.Uint64
	sealedMmapRateLimited          atomic.Uint64
	dirtyReadCacheFiles            atomic.Int64
}

// PreparedReadProfile reports the configuration that bounds value-log reads
// made while planning and publishing a prepared ordered-root mutation. It is
// allocation-free; callers must account for both encoded and decoded record
// scratch before entering a read path.
type PreparedReadProfile struct {
	RegisteredFiles              uint64
	MaxRecordBytes               int64
	HasDictionaryLookup          bool
	HasTemplateLookup            bool
	TemplateMaxDecodedBytes      int
	TemplateDefinitionCacheSize  int
	GroupedFrameCacheEntries     int
	GroupedFrameCacheMaxRawBytes int
	GroupedFrameCacheMaxBytes    int64
}

// PreparedRecordDictionaryID inspects the record prefix needed to decide
// whether reading ptr could invoke the configured dictionary callback. It does
// not read or allocate the record payload. Prepared publishers use this before
// every leaf-log read so an installed-but-unused callback is admissible while a
// dictionary-compressed source record is rejected before lookup or codec-cache
// allocation.
func (m *Manager) PreparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	if m == nil {
		return 0, errors.New("valuelog: nil manager")
	}
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return 0, err
	}
	defer m.releaseFileBorrow(f)
	return f.preparedRecordDictionaryID(ptr)
}

// PreparedRecordDictionaryID reads only the fixed record/frame header prefix
// and returns the dictionary ID (0 when non-dictionary-encoded).
func (f *File) PreparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	return f.preparedRecordDictionaryID(ptr)
}

func (f *File) preparedRecordDictionaryID(ptr page.ValuePtr) (uint64, error) {
	if f == nil || f.readerAt() == nil || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return 0, ErrCorrupt
	}
	if err := f.ensureCurrentWritableReadableFor(ptr); err != nil {
		return 0, err
	}
	start := int64(ptr.Offset - valueLogRecordCRCPrefixBytes)
	var header [HeaderSize]byte
	if _, err := f.readAt(header[:], start); err != nil {
		return 0, err
	}
	if header[4] != Version {
		return 0, ErrCorrupt
	}
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return 0, ErrRecordTooLarge
	}
	if !page.ValuePtrRecordLengthHintMatches(ptr, uint32(headerWithoutCRC)+valueLen) {
		return 0, ErrCorrupt
	}
	if header[5]&recordFlagGrouped == 0 {
		if page.ValuePtrIsGrouped(ptr) {
			return 0, ErrCorrupt
		}
		return 0, nil
	}
	if !page.ValuePtrIsGrouped(ptr) || valueLen < FrameHeaderSize {
		return 0, ErrCorrupt
	}
	var frame [FrameHeaderSize]byte
	if _, err := f.readAt(frame[:], start+HeaderSize); err != nil {
		return 0, err
	}
	if frame[0] != FrameVersion || frame[2] == 0 || frame[2] > MaxFrameK {
		return 0, ErrCorrupt
	}
	if frame[1]&FrameFlagCompressed == 0 {
		return 0, nil
	}
	return binary.LittleEndian.Uint64(frame[4:12]), nil
}

func (m *Manager) PreparedReadProfile() PreparedReadProfile {
	var profile PreparedReadProfile
	if m == nil {
		return profile
	}
	m.mu.RLock()
	profile.RegisteredFiles = uint64(len(m.files))
	profile.HasDictionaryLookup = m.dictLookup != nil
	profile.HasTemplateLookup = m.templateLookup != nil
	profile.TemplateMaxDecodedBytes = m.templateDecodeOpts.MaxDecodedBytes
	profile.TemplateDefinitionCacheSize = m.templateDecodeOpts.DefCacheSize
	profile.GroupedFrameCacheEntries = m.groupedFrameCacheEntries
	profile.GroupedFrameCacheMaxRawBytes = m.groupedFrameCacheMaxRaw
	profile.GroupedFrameCacheMaxBytes = m.groupedFrameCacheMaxBytes
	m.mu.RUnlock()
	// MaxRecordSize is a process configuration variable rather than Manager
	// state. Production sets it before opening DBs; concurrent mutation is not
	// supported by the record readers themselves.
	profile.MaxRecordBytes = limits.MaxRecordSize
	return profile
}

func NewManager(dir string) (*Manager, error) {
	return NewManagerWithStableResourcePinRegistry(dir, nil)
}

// NewEmptyManager creates a Manager scoped to dir without scanning existing
// segment files or quarantine directories on disk. Callers register only the
// exact segments they own via RegisterSegment (e.g. private staging readers on
// an already-open DB whose live directory may have in-flight deferred zombie
// segment deletions).
func NewEmptyManager(dir string) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, nil, false, false, false)
}

// NewManagerWithStableResourcePinRegistry installs the DB-scoped physical
// identity gate before the initial directory scan, so every tracked handle is
// observed from the moment it becomes deletable.
func NewManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, true, true, true)
}

// NewManagerForBoundedRecoveryWithStableResourcePinRegistry installs the
// identity gate and reconciles stable-delete intents without enumerating value
// log segments. Recovery callers must RegisterSegment every exact path named by
// their bounded durable inventory before taking a CurrentSetNoRefresh snapshot.
func NewManagerForBoundedRecoveryWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, true, false, true)
}

// NewReadOnlyManagerWithStableResourcePinRegistry opens segment handles
// without reconciling interrupted stable deletions. Pending quarantine intents
// fail with ErrStableDeleteRecoveryRequired and are left untouched.
func NewReadOnlyManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, false, true, true)
}

// NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry is the
// read-only counterpart of NewManagerForBoundedRecoveryWithStableResourcePinRegistry.
// It rejects pending stable-delete intents but does not enumerate segments.
func NewReadOnlyManagerForBoundedRecoveryWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry) (*Manager, error) {
	return newManagerWithStableResourcePinRegistry(dir, registry, false, false, true)
}

func newManagerWithStableResourcePinRegistry(dir string, registry *rootpublication.IdentityPinRegistry, recoverStableDeletes, refresh, prepareDir bool) (*Manager, error) {
	metadata := registry.MetadataOwner()
	charge := uint64(0)
	if metadata != nil {
		charge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(Manager{})))
		if err := metadata.AddPending(charge); err != nil {
			return nil, err
		}
	}
	m := &Manager{producerMetadata: metadata, producerCharge: charge,
		dir:                         dir,
		files:                       make(map[uint32]*File),
		currentWritableByLane:       make(map[uint32]uint32),
		groupedFrameCacheEntries:    defaultGroupedFrameCacheEntries,
		groupedFrameCacheMaxRaw:     defaultGroupedFrameCacheMaxRawBytes,
		groupedFrameCacheMaxBytes:   defaultGroupedFrameCacheMaxBytes,
		readHandles:                 newSharedReadFilePool(),
		stableResourcePins:          registry,
		recoveredStableDeleteDirs:   make(map[string]bool),
		stableDeleteRecoveryEnabled: recoverStableDeletes,
	}
	m.groupedFrameCacheBudget = newGroupedFrameCacheBudgetWithEvict(defaultGroupedFrameCacheMaxBytes, m.evictGroupedFrameCacheBytes)
	var err error
	if refresh {
		err = m.Refresh()
	} else if prepareDir {
		err = m.prepareScanDir(dir)
	}
	if err != nil {
		return nil, errors.Join(err, m.Close())
	}
	return m, nil
}

func (m *Manager) SetDisableReadChecksum(disable bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.disableReadChecksum = disable
}

// SetDeferredDeletionSync installs the durability boundary used when a zombie
// segment can only be unlinked after its final snapshot or identity pin is
// released. Immediate maintenance removals remain owned by their caller so a
// caller can batch one directory sync across multiple unlinks.
func (m *Manager) SetDeferredDeletionSync(sync func(dir string, resource durabilitycut.Resource) error) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.deferredDeletionSync = sync
	m.mu.Unlock()
}

func (m *Manager) syncDeferredDeletion(path string) error {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	sync := m.deferredDeletionSync
	m.mu.RUnlock()
	if sync == nil {
		return nil
	}
	return sync(filepath.Dir(path), segmentNamespaceResource(path))
}

// SetCurrentWritableMmapEnabled enables persistent read-only mmap views for
// current writable value-log segments owned by this manager.
func (m *Manager) SetCurrentWritableMmapEnabled(enabled bool) {
	if m == nil {
		return
	}
	m.currentWritableMmap.Store(enabled)
}

// NoteFlushedFileSize records the monotonic kernel-written byte frontier for
// fileID so active-segment mmap readers can verify end <= verifiedFileSize in
// a single atomic load without calling Stat().
func (m *Manager) NoteFlushedFileSize(fileID uint32, size int64) {
	if m == nil || fileID == 0 || size <= 0 {
		return
	}
	m.mu.RLock()
	f := m.files[fileID]
	m.mu.RUnlock()
	if f != nil {
		f.noteVerifiedFileSize(size)
	}
}

// SetSkipCurrentMappedLeafFrameCache skips decoded frame admission on mapped
// reads of current leaf segments when the caller already caches decoded pages.
func (m *Manager) SetSkipCurrentMappedLeafFrameCache(skip bool) {
	m.skipCurrentLeafMmapCache.Store(skip)
}

// SetMultiCurrentWritableLane allows multiple physical files with the same
// encoded lane id to remain current-writable at the same time. This is used for
// TreeDB leaf-log append lanes, where the reserved lane id identifies the leaf
// log class while file ids still identify independent writer streams.
func (m *Manager) SetMultiCurrentWritableLane(lane uint32, enabled bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !enabled {
		if m.multiCurrentWritableLanes != nil {
			delete(m.multiCurrentWritableLanes, lane)
		}
		return
	}
	if m.multiCurrentWritableLanes == nil {
		m.multiCurrentWritableLanes = make(map[uint32]bool)
	}
	m.multiCurrentWritableLanes[lane] = true
}

// SetCurrentWritableReadBarrier installs an optional callback that is invoked
// before reading a segment still marked currentWritable. Cached mode uses this
// to flush the owning writer so backend-internal tree reads do not observe EOF
// from still-buffered grouped records.
func (m *Manager) SetCurrentWritableReadBarrier(fn func(fileID uint32) error) {
	if fn == nil {
		m.SetCurrentWritableReadBarrierWithSize(nil)
		return
	}
	m.SetCurrentWritableReadBarrierWithSize(func(fileID uint32) (int64, error) {
		return -1, fn(fileID)
	})
}

// SetCurrentWritableReadBarrierWithSize is like SetCurrentWritableReadBarrier,
// but lets the callback return the current on-disk size after its flush barrier.
// A positive size is used as a file-size hint for current-writable mmap reads.
func (m *Manager) SetCurrentWritableReadBarrierWithSize(fn func(fileID uint32) (int64, error)) {
	if m == nil {
		return
	}
	if fn == nil {
		var cleared func(fileID uint32) (int64, error)
		m.currentWritableReadBarrier.Store(cleared)
		return
	}
	m.currentWritableReadBarrier.Store(fn)
	// Installing a new read barrier invalidates any prior verifiedFileSize fast
	// path on currently writable segments so subsequent reads consult the new
	// barrier before trusting cached flush frontiers.
	m.mu.RLock()
	for _, f := range m.files {
		if f != nil && f.currentWritable.Load() {
			f.verifiedFileSize.Store(0)
		}
	}
	m.mu.RUnlock()
}

func (m *Manager) currentWritableBarrier() func(uint32) (int64, error) {
	if m == nil {
		return nil
	}
	if v := m.currentWritableReadBarrier.Load(); v != nil {
		if fn, ok := v.(func(uint32) (int64, error)); ok {
			return fn
		}
	}
	return nil
}

func (f *File) EnsureCurrentWritableReadableFor(ptr page.ValuePtr) error {
	return f.ensureCurrentWritableReadableFor(ptr)
}

func (f *File) ensureCurrentWritableReadable() error {
	return f.ensureCurrentWritableReadableFor(page.ValuePtr{})
}

func (f *File) ensureCurrentWritableReadableFor(ptr page.ValuePtr) error {
	if f == nil || !f.currentWritable.Load() || f.manager == nil {
		return nil
	}
	if currentWritableRecordKnownReadable(f, ptr) {
		return nil
	}
	if barrier := f.manager.currentWritableBarrier(); barrier != nil {
		size, err := barrier(f.ID)
		if err != nil {
			return err
		}
		if size > 0 {
			f.noteVerifiedFileSize(size)
		}
	}
	return nil
}

func currentWritableRecordKnownReadable(f *File, ptr page.ValuePtr) bool {
	// ValuePtr offsets point just after the record CRC prefix. Offsets before
	// that prefix cannot be converted back to a complete record range.
	if f == nil || ptr.Offset < valueLogRecordCRCPrefixBytes {
		return false
	}
	recordLen := page.ValuePtrRecordLength(ptr)
	if recordLen == 0 {
		return false
	}
	end := ptr.Offset + uint64(recordLen)
	// verifiedFileSize is int64-backed, so only use the fast path when the
	// computed exclusive end is representable without overflow or sign loss.
	if end < ptr.Offset || end > uint64(math.MaxInt64) {
		return false
	}
	return f.verifiedFileSize.Load() >= int64(end)
}

func (m *Manager) ReadChecksumEnabled() bool {
	if m == nil {
		return true
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return !m.disableReadChecksum
}

func (m *Manager) SetDictLookup(lookup DictLookup) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dictLookup = lookup
	for _, f := range m.files {
		f.dictLookup = lookup
	}
}

// SetCipher configures an optional FrameCipher for decrypting encrypted
// value-log frames across all registered and future segment files.
func (m *Manager) SetCipher(c *crypto.FrameCipher) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cipher = c
	for _, f := range m.files {
		f.cipher = c
		if cache := f.groupedFrameCache.Load(); cache != nil {
			cache.clear()
		}
		f.cacheMu.Lock()
		f.cacheStart.Store(-1)
		f.setCacheRawLocked(nil, false)
		f.cacheMu.Unlock()
	}
}

// Cipher returns the configured FrameCipher, or nil when encryption is disabled.
func (m *Manager) Cipher() *crypto.FrameCipher {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cipher
}

func (m *Manager) SetTemplateLookup(lookup TemplateLookup, opts templ.DecodeOptions) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.templateLookup = lookup
	m.templateDecodeOpts = opts
	m.templateDefCache = newTemplateDefCache(opts.DefCacheSize)
	for _, f := range m.files {
		f.templateLookup = lookup
		f.templateDecodeOpts = opts
		f.templateDefCache = m.templateDefCache
	}
}

// EvictTemplateDefs removes the given template IDs from the manager's decoded
// template definition cache.
func (m *Manager) EvictTemplateDefs(ids []uint64) {
	if m == nil || len(ids) == 0 {
		return
	}
	m.mu.RLock()
	cache := m.templateDefCache
	m.mu.RUnlock()
	if cache != nil {
		cache.Delete(ids)
	}
}

func (m *Manager) SetGroupedFrameCacheEntries(entries int) {
	if entries < 0 {
		entries = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheEntries = entries
	for _, f := range m.files {
		f.setGroupedFrameCacheEntries(entries)
	}
}

func (m *Manager) SetGroupedFrameCacheMaxRawBytes(maxRaw int) {
	if maxRaw < 0 {
		maxRaw = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheMaxRaw = maxRaw
	for _, f := range m.files {
		f.setGroupedFrameCacheMaxRawBytes(maxRaw)
	}
}

// SetGroupedFrameCacheMaxBytes configures the manager-wide decoded grouped-frame
// byte budget. A value <= 0 disables the byte budget while preserving entry and
// per-frame raw-size bounds.
func (m *Manager) SetGroupedFrameCacheMaxBytes(maxBytes int64) {
	if m == nil {
		return
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.groupedFrameCacheMaxBytes = maxBytes
	if m.groupedFrameCacheBudget == nil {
		m.groupedFrameCacheBudget = newGroupedFrameCacheBudgetWithEvict(maxBytes, m.evictGroupedFrameCacheBytes)
	} else {
		m.groupedFrameCacheBudget.setLimit(maxBytes)
	}
	for _, f := range m.files {
		f.setGroupedFrameCacheMaxBytes(maxBytes)
	}
}

// ShareGroupedFrameCacheBudget attaches m to primary's grouped-frame cache
// byte budget and mirrors primary's configured entry/raw/byte limits so layered
// managers (such as caching.DB.valueLogReader and backend.DB.valueLogManager)
// share a single combined heap budget instead of duplicating cache retention.
func (m *Manager) ShareGroupedFrameCacheBudget(primary *Manager) {
	if m == nil || primary == nil || m == primary {
		return
	}
	primary.mu.RLock()
	entries := primary.groupedFrameCacheEntries
	maxRaw := primary.groupedFrameCacheMaxRaw
	maxBytes := primary.groupedFrameCacheMaxBytes
	budget := primary.groupedFrameCacheBudget
	primary.mu.RUnlock()

	m.detachSharedGroupedFrameBudget()

	primary.groupedFramePeersMu.Lock()
	alreadyRegistered := false
	for _, peer := range primary.groupedFramePeers {
		if peer == m {
			alreadyRegistered = true
			break
		}
	}
	if !alreadyRegistered {
		primary.groupedFramePeers = append(primary.groupedFramePeers, m)
	}
	primary.groupedFramePeersMu.Unlock()

	m.mu.Lock()
	m.groupedFrameBudgetOwner = primary
	m.groupedFrameCacheEntries = entries
	m.groupedFrameCacheMaxRaw = maxRaw
	m.groupedFrameCacheMaxBytes = maxBytes
	m.groupedFrameCacheBudget = budget
	for _, f := range m.files {
		f.setGroupedFrameCacheBudget(budget)
		f.setGroupedFrameCacheMaxBytes(maxBytes)
		f.setGroupedFrameCacheEntries(entries)
		f.setGroupedFrameCacheMaxRawBytes(maxRaw)
	}
	m.mu.Unlock()
}

func (m *Manager) detachSharedGroupedFrameBudget() {
	if m == nil {
		return
	}
	m.mu.Lock()
	owner := m.groupedFrameBudgetOwner
	m.groupedFrameBudgetOwner = nil
	m.mu.Unlock()
	if owner == nil {
		return
	}
	owner.groupedFramePeersMu.Lock()
	for i, peer := range owner.groupedFramePeers {
		if peer == m {
			last := len(owner.groupedFramePeers) - 1
			owner.groupedFramePeers[i] = owner.groupedFramePeers[last]
			owner.groupedFramePeers[last] = nil
			owner.groupedFramePeers = owner.groupedFramePeers[:last]
			break
		}
	}
	owner.groupedFramePeersMu.Unlock()
}

// HasRetainedReadCaches reports whether any segment tracked by m retains
// decoded grouped-frame cache entries, single-frame prefix cache state, or
// per-file decode scratch buffers. It uses non-blocking lock admission so
// retention probes never stall active readers or segment registration/retirement.
func (m *Manager) HasRetainedReadCaches() bool {
	if m == nil || m.closingAtomic.Load() || m.dirtyReadCacheFiles.Load() <= 0 {
		return false
	}
	if !m.mu.TryRLock() {
		return m.dirtyReadCacheFiles.Load() > 0
	}
	defer m.mu.RUnlock()
	if m.closing || m.dirtyReadCacheFiles.Load() <= 0 {
		return false
	}
	for _, f := range m.files {
		if f.hasRetainedReadCaches() {
			return true
		}
	}
	return false
}

// ClearGroupedFrameCache drops all decoded grouped-frame cache entries and
// per-file decode scratch buffers across every segment tracked by m.
func (m *Manager) ClearGroupedFrameCache() {
	if m == nil || m.closingAtomic.Load() || m.dirtyReadCacheFiles.Load() <= 0 {
		return
	}
	var files []*File
	m.mu.RLock()
	if !m.closing && m.dirtyReadCacheFiles.Load() > 0 {
		for _, f := range m.files {
			if f != nil && f.readCacheState.Load()&fileReadCacheDirtyBit != 0 {
				if files == nil {
					files = make([]*File, 0, len(m.files))
				}
				files = append(files, f)
			}
		}
	}
	m.mu.RUnlock()
	for _, f := range files {
		f.dropReadCaches()
	}
}

// PurgeReadCachesNonBlocking drops unpinned decoded grouped-frame, prefix, and
// per-file decode scratch buffers across segments tracked by m on a best-effort
// non-blocking basis, skipping busy managers or per-file locks.
func (m *Manager) PurgeReadCachesNonBlocking() {
	if m == nil || m.closingAtomic.Load() || m.dirtyReadCacheFiles.Load() <= 0 {
		return
	}
	if !m.mu.TryRLock() {
		return
	}
	var files []*File
	if !m.closing && m.dirtyReadCacheFiles.Load() > 0 {
		for _, f := range m.files {
			if f != nil && f.readCacheState.Load()&fileReadCacheDirtyBit != 0 {
				if files == nil {
					files = make([]*File, 0, len(m.files))
				}
				files = append(files, f)
			}
		}
	}
	m.mu.RUnlock()
	for _, f := range files {
		f.dropReadCachesNonBlocking()
	}
}

// evictGroupedFrameCacheBytes performs strictly non-blocking eviction across
// peer files and sibling shards when a store needs space under a saturated
// manager-wide byte budget. All locks acquired here use TryRLock/TryLock so it
// can never deadlock with the caller's locked shard, concurrent configuration
// resets, or peer evictions.
func (m *Manager) evictGroupedFrameCacheBytes(_ *groupedFrameCache, need int) bool {
	if m == nil || need <= 0 {
		return false
	}
	freed := m.evictGroupedFrameCacheBytesLocal(need)
	if freed >= need {
		return true
	}
	if m.groupedFramePeersMu.TryRLock() {
		for _, peer := range m.groupedFramePeers {
			if peer == nil || peer.closingAtomic.Load() {
				continue
			}
			freed += peer.evictGroupedFrameCacheBytesLocal(need - freed)
			if freed >= need {
				break
			}
		}
		m.groupedFramePeersMu.RUnlock()
	}
	return freed > 0
}

func (m *Manager) evictGroupedFrameCacheBytesLocal(need int) int {
	if m == nil || need <= 0 {
		return 0
	}
	if !m.mu.TryRLock() {
		return 0
	}
	defer m.mu.RUnlock()
	if m.closing || len(m.files) == 0 {
		return 0
	}
	freed := 0
	cursor := m.groupedFrameEvictCursor.Add(1)
	for _, f := range m.files {
		if f == nil || f.closed.Load() {
			continue
		}
		cache := f.groupedFrameCache.Load()
		if cache == nil || len(cache.shards) == 0 || cache.retained() == 0 {
			continue
		}
		evicted := 0
		for cache.windowCap > 0 && cache.windowHasEntries.Load() && evicted < 8 {
			got := cache.tryEvictOldestFromScanWindow()
			if got <= 0 {
				break
			}
			evicted++
			freed += got
			if freed >= need {
				return freed
			}
		}
		if cache.retained() == 0 {
			continue
		}
		n := len(cache.shards)
		start := int(cursor % uint64(n))
		for i := 0; i < n && evicted < 8; i++ {
			idx := (start + i) % n
			if !cache.shards[idx].allocated.Load() || cache.shards[idx].liveCount.Load() <= 0 {
				continue
			}
			if got := cache.tryEvictOldestFromShard(idx); got > 0 {
				evicted++
				freed += got
				if freed >= need {
					return freed
				}
			}
		}
	}
	return freed
}

func (m *Manager) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closeDone != nil {
		done := m.closeDone
		m.mu.Unlock()
		<-done
		m.mu.RLock()
		err := m.closeErr
		m.mu.RUnlock()
		return err
	}
	m.closeDone = make(chan struct{})
	m.closing, m.closeRunning = true, true
	m.closingAtomic.Store(true)
	if m.retryStop != nil {
		close(m.retryStop)
	}
	m.mu.Unlock()
	m.retryWorkers.Wait()
	m.detachSharedGroupedFrameBudget()
	m.mu.Lock()
	var terminal *File
	for _, f := range m.files {
		f.terminalWalk.Store(true)
		f.terminalNext = terminal
		terminal = f
	}
	m.mu.Unlock()
	// Terminal exclusion prevents all new registration/destructive admissions.
	// Original read cuts retain their files until the actual last Set release.
	// No user-held cut is synchronously awaited by DB.Close.
	for terminal != nil {
		f := terminal
		terminal, f.terminalNext = f.terminalNext, nil
		if f.RefCount.Load() == 0 {
			_ = m.finishTerminalFile(f)
		}
		f.terminalWalk.Store(false)
		f.refundProducerMetadata()
	}
	m.mu.Lock()
	m.closeRunning = false
	m.resetSealedMmapCooldownsLocked()
	owner, charge := m.detachTerminalMetadataLocked()
	close(m.closeDone)
	err := m.closeErr
	m.mu.Unlock()
	if owner != nil {
		owner.RemovePending(charge)
	}
	return err
}

func (m *Manager) SegmentPath(id uint32) string {
	if m == nil {
		return segmentPath("", id)
	}
	m.mu.RLock()
	if f := m.files[id]; f != nil && strings.TrimSpace(f.Path) != "" {
		path := f.Path
		m.mu.RUnlock()
		return path
	}
	rootDir := m.dir
	m.mu.RUnlock()
	return segmentPath(rootDir, id)
}

// SegmentPath returns the canonical on-disk path for an encoded value-log file
// ID, such as an ID produced by EncodeFileID.
func SegmentPath(dir string, id uint32) string {
	return segmentPath(dir, id)
}

func segmentPath(dir string, id uint32) string {
	seg := page.ValueLogSegmentID(id)
	lane, seq := DecodeSegmentID(seg)
	name := fmt.Sprintf("value-l%d-%06d.log", lane, seq)
	if dir == "" {
		return name
	}
	return filepath.Join(dir, name)
}

// HasSegment reports whether id is already registered and not marked zombie.
// RegisteredFileNoRefresh returns the currently registered non-zombie *File
// for id without allocating a Set snapshot or scanning the filesystem.
func (m *Manager) RegisteredFileNoRefresh(id uint32) *File {
	if m == nil || id == 0 {
		return nil
	}
	m.mu.RLock()
	f := m.files[id]
	m.mu.RUnlock()
	if f == nil || f.IsZombie.Load() {
		return nil
	}
	return f
}

func (m *Manager) HasSegment(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	f := m.files[id]
	m.mu.RUnlock()
	return f != nil && !f.IsZombie.Load()
}

// HasLiveSegment reports whether id is currently registered as an open,
// non-zombie segment with a non-nil file handle (the exact precondition for
// CurrentSubsetNoRefresh and stable-resource capture to resolve id).
func (m *Manager) HasLiveSegment(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	f := m.files[id]
	live := !m.closing && f != nil && !f.IsZombie.Load() && !f.closed.Load() && f.readerAt() != nil
	m.mu.RUnlock()
	return live
}

// RefreshScanCount returns the number of directory scans performed by Refresh().
// This is used in tests and profiling to guard against accidental rescan loops.
func (m *Manager) RefreshScanCount() uint64 {
	if m == nil {
		return 0
	}
	return m.refreshScans.Load()
}

// HideUnpublishedSegment marks fileID as an in-flight unpublished segment so
// directory scans in Refresh skip it until it is explicitly registered or
// unlinked. Calls are reference-counted per fileID and shared across managers
// attached via ShareReadHandles.
func (m *Manager) HideUnpublishedSegment(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	if m.hiddenUnpublished == nil {
		m.hiddenUnpublished = newUnpublishedSegmentSet()
	}
	m.hiddenUnpublished.hide(fileID)
	m.mu.Unlock()
}

// UnhideUnpublishedSegment releases one hidden mark placed by
// HideUnpublishedSegment.
func (m *Manager) UnhideUnpublishedSegment(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	if m.hiddenUnpublished != nil {
		m.hiddenUnpublished.unhide(fileID)
	}
	m.mu.Unlock()
}

// IsUnpublishedSegment reports whether fileID currently carries an active
// hidden-unpublished mark.
func (m *Manager) IsUnpublishedSegment(fileID uint32) bool {
	if m == nil || fileID == 0 {
		return false
	}
	m.mu.RLock()
	hidden := m.hiddenUnpublished.isHidden(fileID)
	m.mu.RUnlock()
	return hidden
}

// Refresh scans the directory, registers any new segments, and reconciles
// unpinned non-zombie segment observations whose identities are already retired
// in the shared pin registry.
func (m *Manager) Refresh() error {
	if err := m.refreshDiscover(); err != nil {
		return err
	}
	return m.ReconcileRetiredSegments()
}

// refreshDiscover scans configured segment directories and registers new live
// segments without running unrelated secondary retired-segment reconciliation.
// Lazy read lookup (fileFor) uses this so a conflict on an unrelated retired
// segment cannot block reading a newly discovered live segment.
func (m *Manager) refreshDiscover() error {
	m.refreshScans.Add(1)
	m.mu.RLock()
	if m.closing {
		m.mu.RUnlock()
		return os.ErrClosed
	}
	dirs := make([]string, 0, 1+len(m.extraScanDirs))
	dirs = append(dirs, m.dir)
	if len(m.extraScanDirs) > 0 {
		dirs = append(dirs, m.extraScanDirs...)
	}
	m.mu.RUnlock()
	for _, dir := range dirs {
		if m.stableDeleteRecoveryEnabled {
			if err := m.recoverStableDeleteDirOnce(dir); err != nil {
				return err
			}
		} else if err := requireNoStableDeleteQuarantines(dir); err != nil {
			return err
		}
		segments, err := currentScanSegmentPaths()(dir)
		if err != nil {
			return err
		}
		m.mu.Lock()
		if m.retiredCount != 0 {
			// Retirement owns these paths independently of live discovery,
			// which can omit directories, missing names, or other entry types.
			// Use the cached identity; the retired handle may already be closed.
			for _, existing := range m.files {
				if !existing.IsZombie.Load() || filepath.Clean(filepath.Dir(existing.Path)) != filepath.Clean(dir) {
					continue
				}
				if err := validateRetirementPath(existing, existing.retirementIdentity); err != nil {
					m.mu.Unlock()
					return err
				}
			}
		}
		for _, seg := range segments {
			hidden := m.hiddenUnpublished
			if hidden != nil {
				// Hold the shared hidden-set read lock from membership check
				// through discovery registration so a concurrent Hide + create
				// cannot slip between the check and os.Open on a stale listing.
				hidden.mu.RLock()
				if hidden.counts[seg.id] > 0 {
					hidden.mu.RUnlock()
					continue
				}
			}
			if existing := m.files[seg.id]; existing != nil && existing.IsZombie.Load() && filepath.Clean(existing.Path) == filepath.Clean(seg.path) {
				if hidden != nil {
					hidden.mu.RUnlock()
				}
				// Retirement owns this entry until deletion (including any retry)
				// completes. Its handle may already be closed before unlink, so
				// refresh must neither stat it nor resurrect it as a live segment.
				continue
			}
			err := m.registerSegmentLocked(seg.path, seg.id, true)
			if hidden != nil {
				hidden.mu.RUnlock()
			}
			if err != nil {
				cleanupRefused := m.closeErr != nil
				m.mu.Unlock()
				// Error traversal can consult the same original Manager receipt.
				// A physical cleanup refusal is terminal even when its causes also
				// include the benign discovery-race sentinel.
				if !cleanupRefused && errors.Is(err, os.ErrNotExist) {
					// Online rewrite/GC can delete a segment after listSegments() sees it
					// but before we open it. Treat that as a benign refresh race and
					// keep scanning the remaining segments.
					m.mu.Lock()
					continue
				}
				return err
			}
		}
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) recoverStableDeleteDirOnce(dir string) error {
	if m == nil {
		return nil
	}
	dir = filepath.Clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recoveredStableDeleteDirs == nil {
		m.recoveredStableDeleteDirs = make(map[string]bool)
	}
	if m.recoveredStableDeleteDirs[dir] {
		return nil
	}
	if err := recoverStableDeleteQuarantines(dir); err != nil {
		return err
	}
	m.recoveredStableDeleteDirs[dir] = true
	return nil
}

func (m *Manager) AddScanDir(dir string) error {
	return m.addScanDir(dir, true)
}

// AddScanDirForBoundedRecovery adds a permitted resource namespace and
// reconciles its stable-delete state without enumerating segment files.
func (m *Manager) AddScanDirForBoundedRecovery(dir string) error {
	return m.addScanDir(dir, false)
}

func (m *Manager) addScanDir(dir string, refresh bool) error {
	if m == nil || dir == "" || dir == m.dir {
		return nil
	}
	m.mu.Lock()
	for _, existing := range m.extraScanDirs {
		if existing == dir {
			m.mu.Unlock()
			return nil
		}
	}
	m.extraScanDirs = append(m.extraScanDirs, dir)
	m.mu.Unlock()
	if refresh {
		return m.Refresh()
	}
	return m.prepareScanDir(dir)
}

func (m *Manager) prepareScanDir(dir string) error {
	if m == nil {
		return nil
	}
	if m.stableDeleteRecoveryEnabled {
		return m.recoverStableDeleteDirOnce(dir)
	}
	return requireNoStableDeleteQuarantines(dir)
}

// RegisterSegment registers a newly created segment without scanning the
// filesystem. Callers that create value-log segments in-process should use this
// on the hot path so CurrentSetNoRefresh remains sufficient for immediate
// publish/read-after-write visibility.
func (m *Manager) RegisterSegment(path string, id uint32) error {
	if !m.RetainSnapshotWrapper() {
		return os.ErrClosed
	}
	defer m.ReleaseSnapshotWrapper()

	m.mu.RLock()
	if m.closing {
		m.mu.RUnlock()
		return os.ErrClosed
	}
	if _, ok := m.files[id]; ok {
		m.mu.RUnlock()
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.registerSegmentLocked(path, id, false)
	}
	dictLookup := m.dictLookup
	templateLookup := m.templateLookup
	templateDecodeOpts := m.templateDecodeOpts
	templateDefCache := m.templateDefCache
	metadata := m.producerMetadata
	m.mu.RUnlock()

	charge := uint64(0)
	if metadata != nil {
		charge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(File{}))) +
			retainedalloc.AllocationCharge(2*uint64(len(path))+128+3*retirementParentRetentionEnvelope)
		if err := metadata.AddPending(charge); err != nil {
			return err
		}
	}

	f, err := currentOpenSegmentFile()(path, id, dictLookup, templateLookup, templateDecodeOpts, templateDefCache)
	if err != nil {
		if f == nil {
			if metadata != nil {
				metadata.RemovePending(charge)
			}
			return err
		}
		actual := f.Close()
		for i := range f.constructionParents {
			actual = errors.Join(actual, f.closeConstructionParent(i))
		}
		if actual != nil {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.fileAliases.Add(1)
			f.producerMetadata, f.producerCharge, f.manager = metadata, charge, m
			f.terminalAttempted, f.terminalErr = true, errors.Join(err, actual)
			if metadata != nil {
				metadata.CleanupFailed()
			}
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		if metadata != nil {
			metadata.RemovePending(charge)
		}
		return err
	}
	// Both constructor-only parents were actually consumed and scrubbed. Their
	// temporary overlap contribution ends here; the enlarged File header stays.
	if metadata != nil && f.constructionParents == ([2]*os.File{}) {
		temporary := 2 * retirementParentRetentionEnvelope
		charge -= temporary
		metadata.RemovePending(temporary)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		closeErr := f.Close()
		for i := range f.constructionParents {
			closeErr = errors.Join(closeErr, f.closeConstructionParent(i))
		}
		if closeErr != nil {
			m.fileAliases.Add(1)
			f.producerMetadata, f.producerCharge, f.manager = metadata, charge, m
			f.terminalAttempted, f.terminalErr = true, errors.Join(os.ErrClosed, closeErr)
			if metadata != nil {
				metadata.CleanupFailed()
			}
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		if metadata != nil {
			metadata.RemovePending(charge)
		}
		return os.ErrClosed
	}
	if m.files == nil {
		m.files = make(map[uint32]*File, 16)
	}
	if _, ok := m.files[id]; ok {
		closeErr := f.Close()
		for i := range f.constructionParents {
			closeErr = errors.Join(closeErr, f.closeConstructionParent(i))
		}
		if closeErr != nil {
			m.fileAliases.Add(1)
			f.producerMetadata, f.producerCharge, f.manager = metadata, charge, m
			f.terminalAttempted, f.terminalErr = true, closeErr
			if metadata != nil {
				metadata.CleanupFailed()
			}
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		if metadata != nil {
			metadata.RemovePending(charge)
		}
		return m.registerSegmentLocked(path, id, false)
	}
	return m.finishRegisterSegmentLocked(id, f, metadata, charge, false)
}

func (m *Manager) registerSegmentLocked(path string, id uint32, discovery bool) error {
	if m.closing {
		return os.ErrClosed
	}
	if m.files == nil {
		m.files = make(map[uint32]*File, 16)
	}
	if existing, ok := m.files[id]; ok {
		if filepath.Clean(existing.Path) != filepath.Clean(path) {
			return fmt.Errorf("%w: value-log file id %d already names %q, not %q", rootpublication.ErrResourceConflict, id, existing.Path, path)
		}
		if discovery && existing.deletionAdmissions > 0 {
			return nil
		}
		openInfo, openErr := existing.File.Stat()
		pathInfo, pathErr := os.Stat(path)
		if openErr != nil {
			return errors.Join(openErr, pathErr)
		}
		retired := existing.stableObserved && m.stableResourcePins != nil && m.stableResourcePins.IsRetired(existing.stableIdentity)
		if pathErr != nil {
			if discovery && isPendingDeleteSegmentPath(existing, path, pathErr, retired) {
				return nil
			}
			return pathErr
		}
		if !os.SameFile(openInfo, pathInfo) {
			if discovery && isPendingDeleteOrSameSegmentPath(existing, path, retired) {
				return nil
			}
			return fmt.Errorf("%w: value-log file id %d path was rebound", rootpublication.ErrResourceConflict, id)
		}
		return nil
	}
	metadata := m.producerMetadata
	charge := uint64(0)
	if metadata != nil {
		charge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(File{}))) +
			retainedalloc.AllocationCharge(2*uint64(len(path))+128+3*retirementParentRetentionEnvelope)
		if err := metadata.AddPending(charge); err != nil {
			return err
		}
	}
	f, err := currentOpenSegmentFile()(path, id, m.dictLookup, m.templateLookup, m.templateDecodeOpts, m.templateDefCache)
	if err != nil {
		if f == nil {
			if metadata != nil {
				metadata.RemovePending(charge)
			}
			return err
		}
		m.fileAliases.Add(1)
		f.producerMetadata, f.producerCharge, f.manager = metadata, charge, m
		// A partial original callback may return its payload before complete
		// disposal. Consume each still-unattempted constituent once.
		actual := f.Close()
		for i := range f.constructionParents {
			actual = errors.Join(actual, f.closeConstructionParent(i))
		}
		if actual != nil {
			f.terminalAttempted, f.terminalErr = true, errors.Join(err, actual)
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		f.producerDetached.Store(true)
		f.refundProducerMetadata()
		return err
	}
	// Both constructor-only parents were actually consumed and scrubbed. Their
	// temporary overlap contribution ends here; the enlarged File header stays.
	if metadata != nil && f.constructionParents == ([2]*os.File{}) {
		temporary := 2 * retirementParentRetentionEnvelope
		charge -= temporary
		metadata.RemovePending(temporary)
	}
	return m.finishRegisterSegmentLocked(id, f, metadata, charge, discovery)
}

func (m *Manager) finishRegisterSegmentLocked(id uint32, f *File, metadata *retainedalloc.Owner, charge uint64, discovery bool) error {
	f.producerMetadata, f.producerCharge = metadata, charge
	if err := validateRegisteredSegmentAuthority(f); err != nil {
		if m.stableResourcePins != nil || !errors.Is(err, rootpublication.ErrStableIdentityUnsupported) {
			closeErr := f.Close()
			if closeErr == nil {
				f.producerDetached.Store(true)
				f.refundProducerMetadata()
			}
			if closeErr != nil {
				m.fileAliases.Add(1)
				f.manager, f.terminalAttempted, f.terminalErr = m, true, errors.Join(err, closeErr)
				m.retainOriginalFileFailureLocked(f)
				return m.closeErr
			}
			return err
		}
	}
	m.fileAliases.Add(1)
	f.manager = m
	f.cipher = m.cipher
	f.dictLookup = m.dictLookup
	f.templateLookup = m.templateLookup
	f.templateDecodeOpts = m.templateDecodeOpts
	f.templateDefCache = m.templateDefCache
	f.setGroupedFrameCacheBudget(m.groupedFrameCacheBudget)
	f.setGroupedFrameCacheMaxBytes(m.groupedFrameCacheMaxBytes)
	f.setGroupedFrameCacheEntries(m.groupedFrameCacheEntries)
	f.setGroupedFrameCacheMaxRawBytes(m.groupedFrameCacheMaxRaw)
	if err := m.observeStableFileLocked(f); err != nil {
		// Only a refusal from this fresh physical observation may authorize a
		// discovery omission. An arbitrary error chain carrying an old or forged
		// witness (for example from open) grants no permission. Explicit bounded
		// recovery and writer registration always retain the original refusal.
		omitRetiringDiscovery := false
		var retirement *rootpublication.ResourceObservationRetirementError
		if discovery && errors.As(err, &retirement) {
			identity, identityErr := rootpublication.StableIdentityFromFile(f.File)
			if identityErr != nil {
				err = errors.Join(err, identityErr)
			} else {
				omitRetiringDiscovery = rootpublication.SamePhysicalIdentity(retirement.Identity(), identity)
			}
		}
		closeErr := f.Close()
		if closeErr == nil {
			f.producerDetached.Store(true)
			f.refundProducerMetadata()
		}
		if closeErr != nil {
			f.terminalAttempted, f.terminalErr = true, errors.Join(err, closeErr)
			m.retainOriginalFileFailureLocked(f)
			return m.closeErr
		}
		if omitRetiringDiscovery {
			if m.closeErr != nil {
				return errors.Join(err, m.closeErr)
			}
			// The original handle has now closed successfully. No live file or
			// read authority was acquired, just as when unlink precedes open.
			return nil
		}
		return err
	}
	if err := m.attachSharedReadFileLocked(f); err != nil {
		unobsErr := m.unobserveStableFileLocked(f)
		closeErr := f.Close()
		f.terminalAttempted, f.terminalErr = true, errors.Join(err, unobsErr, closeErr)
		if f.producerMetadata != nil {
			f.producerMetadata.CleanupFailed()
		}
		m.retainOriginalFileFailureLocked(f)
		return m.closeErr
	}
	m.files[id] = f
	if !f.currentWritable.Load() {
		if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
			m.trackSealedMmapResidentLocked(f, effectiveMappedFileBytes(f, data))
		}
	}
	return nil
}

// PromoteCurrentWritable marks fileID as current writable. By default this
// seals the previous current segment in the same encoded lane. Lanes enabled via
// SetMultiCurrentWritableLane instead use one current slot per file id unless a
// caller provides a previous file id with PromoteCurrentWritableReplacing.
func (m *Manager) PromoteCurrentWritable(fileID uint32) error {
	return m.PromoteCurrentWritableReplacing(fileID, 0)
}

// PromoteCurrentWritableReplacing marks fileID current-writable and, when
// previousFileID is non-zero, seals that writer's prior current segment even for
// lanes that allow multiple current writers.
func (m *Manager) PromoteCurrentWritableReplacing(fileID, previousFileID uint32) error {
	if m == nil {
		return nil
	}
	lane, _ := DecodeFileID(fileID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.currentWritableByLane == nil {
		m.currentWritableByLane = make(map[uint32]uint32)
	}
	f, ok := m.files[fileID]
	if !ok {
		return &fileNotFoundError{id: fileID}
	}
	key := m.currentWritableKeyLocked(lane, fileID)
	// Clear any sealed-mmap reservation/cooldown owned by the incoming file
	// before demoting the outgoing writer so its reservation is not counted
	// against the sealed budget or left active while writable.
	m.clearSealedMmapCooldownLocked(fileID)
	if previousFileID != 0 && previousFileID != fileID {
		m.demoteCurrentWritableLocked(previousFileID, fileID)
	}
	if prevID, ok := m.currentWritableByLane[key]; ok && prevID != 0 && prevID != fileID {
		m.demoteCurrentWritableLocked(prevID, fileID)
	}
	f.currentWritable.Store(true)
	m.untrackSealedMmapResidentLocked(f)
	f.bumpSealedCodecEpoch()
	m.currentWritableByLane[key] = fileID
	if f.currentWritablePersistentMmapEnabled() && !f.shouldDeferColdReopenMmap() {
		f.reserveCurrentWritableMmapLocked()
	}
	return nil
}

// DemoteCurrentWritable seals fileID if it is currently tracked as writable.
func (m *Manager) DemoteCurrentWritable(fileID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.demoteCurrentWritableLocked(fileID, 0)
}

func (m *Manager) demoteCurrentWritableLocked(fileID, nextCurrentID uint32) {
	if m == nil || fileID == 0 {
		return
	}
	for key, id := range m.currentWritableByLane {
		if id == fileID {
			delete(m.currentWritableByLane, key)
		}
	}
	prev := m.files[fileID]
	if prev == nil {
		return
	}
	prev.remapMu.Lock()
	prev.bumpSealedCodecEpoch()
	prev.currentWritable.Store(false)
	m.clearSealedMmapCooldownLocked(prev.ID)
	if data, _ := prev.mmapData.Load().([]byte); len(data) > 0 {
		if nextCurrentID != 0 && m.allowDemotedCurrentMmapLocked(prev, nextCurrentID) {
			prev.sealedLazyMmapDenied.Store(false)
			prev.sealedLazyMmapDeniedCountCap.Store(0)
			prev.sealedLazyMmapDeniedBytesCap.Store(0)
			m.trackSealedMmapResidentLocked(prev, effectiveMappedFileBytes(prev, data))
		} else if prev.retirePersistentMmapToDeadLocked() {
			m.untrackSealedMmapResidentLocked(prev)
		} else {
			// Dead-mapping cap exhaustion leaves the mapping live as sealed.
			m.trackSealedMmapResidentLocked(prev, effectiveMappedFileBytes(prev, data))
		}
	} else {
		m.untrackSealedMmapResidentLocked(prev)
	}
	prev.remapMu.Unlock()
}

func (m *Manager) currentWritableKeyLocked(lane, fileID uint32) uint32 {
	if m != nil && m.multiCurrentWritableLanes != nil && m.multiCurrentWritableLanes[lane] {
		return fileID
	}
	return lane
}

// CurrentWritableFileIDs returns the registered current writable value-log
// segment IDs. These files may still be held open or mapped and must not be
// physically removed by maintenance cleanup.
func (m *Manager) CurrentWritableFileIDs() []uint32 {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.currentWritableByLane) == 0 {
		return nil
	}
	ids := make([]uint32, 0, len(m.currentWritableByLane))
	for _, id := range m.currentWritableByLane {
		if id == 0 {
			continue
		}
		if f := m.files[id]; f != nil && !f.IsZombie.Load() && f.currentWritable.Load() {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// SetReservedRewriteLane marks lane as owned by an active producer or
// subsystem so RewriteLaneHint and rewrite lane selection skip it.
func (m *Manager) SetReservedRewriteLane(lane uint32, reserved bool) {
	if m == nil || lane >= uint32(len(m.reservedRewriteLanes)) {
		return
	}
	m.mu.Lock()
	m.reservedRewriteLanes[lane] = reserved
	m.mu.Unlock()
}

// ReservedRewriteLanes returns a sorted slice of lanes explicitly reserved away
// from rewrite output selection.
func (m *Manager) ReservedRewriteLanes() []uint32 {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var lanes []uint32
	for l, reserved := range m.reservedRewriteLanes {
		if reserved {
			lanes = append(lanes, uint32(l))
		}
	}
	return lanes
}

// RewriteLaneHint returns a best-effort lane/start-seq hint for creating new
// rewrite segments without scanning the filesystem.
//
// It considers all currently tracked segments (including zombies) to avoid
// immediate lane/seq reuse while deletes are pending.
func (m *Manager) RewriteLaneHint() (lane uint32, startSeq uint32, ok bool) {
	if m == nil {
		return 0, 0, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	const lanes = 256
	var maxSeq [lanes]uint32
	for id := range m.files {
		l, s := DecodeFileID(id)
		if l >= lanes {
			continue
		}
		if s > maxSeq[l] {
			maxSeq[l] = s
		}
	}
	// Lane 255 (ReservedLeafLogLaneID) is the format-reserved outer-leaf
	// namespace, and lane 254 (SystemLaneID) is reserved for raw system-tree
	// records (skipped by SystemMetadataGC and RID-watermark caching).
	// Also skip any lane explicitly reserved for active producers.
	// Reuse the highest non-reserved lane (normally 253) monotonically instead
	// of leaking a fresh lane ID per rewrite; spill downward only when a lane
	// reaches maxSegmentSeq.
	for l := uint32(ReservedLeafLogLaneID - 1); l > 0; l-- {
		if l == SystemLaneID || m.reservedRewriteLanes[l] {
			continue
		}
		if maxSeq[l] < maxSegmentSeq {
			return l, maxSeq[l], true
		}
	}
	return 0, maxSeq[0], true
}

// CurrentSet returns a snapshot of the current value-log files.
func (m *Manager) CurrentSet() *Set {
	_ = m.Refresh()
	return m.CurrentSetNoRefresh()
}

// CurrentSetNoRefresh returns a snapshot of the currently registered value-log
// files without scanning the filesystem for newly created segments.
//
// Callers in hot paths should prefer this when they know no new value-log
// segments can be referenced by the state being published.
func (m *Manager) CurrentSetNoRefresh() *Set {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.currentSetLocked()
}

// RegisteredFileCountNoRefresh includes zombie entries because a later
// CurrentSetNoRefresh still walks the complete registered-file table.
func (m *Manager) RegisteredFileCountNoRefresh() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.files)
}

// CurrentSetNoRefreshWithMaxFiles has the same membership and pinning semantics
// as CurrentSetNoRefresh, but rejects before allocating a snapshot when the
// registered file table exceeds maxFiles. The count and snapshot are protected
// by the same lock, including when registrations race with this call.
func (m *Manager) CurrentSetNoRefreshWithMaxFiles(maxFiles int) (*Set, error) {
	if maxFiles < 0 {
		return nil, fmt.Errorf("value log snapshot: negative file limit %d", maxFiles)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.files) > maxFiles {
		return nil, fmt.Errorf("value log snapshot: %d registered files exceed limit %d", len(m.files), maxFiles)
	}
	return m.currentSetLocked(), nil
}

// CurrentSetNoRefreshForPublication captures the same exact live file edges as
// CurrentSetNoRefresh. An absent physical closure is represented by nil instead
// of an empty owned Set. Limit validation, emptiness and acquisition all observe
// the same locked registry; no file can be registered between those decisions.
// Exported snapshot callers retain the nonnil CurrentSet contract.
func (m *Manager) CurrentSetNoRefreshForPublication(maxFiles *int) (*Set, error) {
	if maxFiles != nil && *maxFiles < 0 {
		return nil, fmt.Errorf("value log snapshot: negative file limit %d", *maxFiles)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if maxFiles != nil && len(m.files) > *maxFiles {
		return nil, fmt.Errorf("value log snapshot: %d registered files exceed limit %d", len(m.files), *maxFiles)
	}
	for _, f := range m.files {
		if !m.closing && !f.IsZombie.Load() && !f.closed.Load() {
			return m.currentSetLocked(), nil
		}
	}
	return nil, nil
}

// CurrentSubsetNoRefresh pins only registered, non-zombie files named by ids.
// Unrelated registrations cannot enlarge this snapshot. The caller releases it
// through Release, just like CurrentSetNoRefresh.
func (m *Manager) CurrentSubsetNoRefresh(ids map[uint32]struct{}) *Set {
	m.mu.RLock()
	defer m.mu.RUnlock()
	files := make(map[uint32]*File, len(ids))
	shape := setRetentionSizes(len(ids))
	for id := range ids {
		if f := m.files[id]; !m.closing && f != nil && !f.IsZombie.Load() && !f.closed.Load() {
			files[id] = f
			shape.addFile(f)
			f.RefCount.Add(1)
		}
	}
	set := &Set{Files: files, disableReadChecksum: m.disableReadChecksum, retentionKnown: true}
	set.retentionShape = shape
	set.RefCount.Store(1)
	return set
}

// RegisteredFileRetentionSizes reports one exact registered file's metadata
// before a subset allocation. Its producer-stamped strings and concrete File
// wrapper are immutable; this call neither refreshes nor enumerates other files.
func (m *Manager) RegisteredFileRetentionSizes(id uint32) (SetRetentionSizes, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	f := m.files[id]
	if m.closing || f == nil || f.IsZombie.Load() || f.closed.Load() {
		return SetRetentionSizes{}, false
	}
	s := setRetentionSizes(1)
	s.addFile(f)
	return s, true
}

// currentSetLocked builds a ref-counted snapshot.
// m.mu must be held (read or write).
func (m *Manager) currentSetLocked() *Set {
	files := make(map[uint32]*File, len(m.files))
	shape := setRetentionSizes(len(m.files))
	for id, f := range m.files {
		if m.closing || f.IsZombie.Load() || f.closed.Load() {
			continue
		}
		files[id] = f
		shape.addFile(f)
		f.RefCount.Add(1)
	}
	s := &Set{
		Files:               files,
		disableReadChecksum: m.disableReadChecksum,
	}
	s.retentionKnown = true
	s.retentionShape = shape
	s.RefCount.Store(1)
	return s
}

func (m *Manager) Read(ptr page.ValuePtr) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.Read(ptr, !m.disableReadChecksum)
}

// ReadUnsafe borrows the segment for the duration of the lookup/read/decode.
// Callers that require a zero-copy mmap slice to remain valid concurrently with
// background retirement reconciliation must pin a Set via CurrentSetNoRefresh
// (or use Read / ReadAppend instead).
func (m *Manager) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafe(ptr, !m.disableReadChecksum)
}

// ReadUnsafeTo borrows the segment for the duration of the lookup/read/decode.
// Callers that require a zero-copy mmap slice (usedDst == false) to remain
// valid concurrently with background retirement reconciliation must pin a Set
// via CurrentSetNoRefresh (or use ReadAppend instead).
func (m *Manager) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, false, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeTo(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *ReadAheadWindow) ([]byte, bool, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, false, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeToWithWindow(ptr, !m.disableReadChecksum, dst, win)
}

func (m *Manager) ReadAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadAppend(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return nil, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadUnsafeAppend(ptr, !m.disableReadChecksum, dst)
}

func (m *Manager) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	return m.ReadUnsafeAppendBatchBounded(ptrs, dst, 0)
}

func (m *Manager) ReadUnsafeAppendBatchBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, error) {
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	var (
		fileID       uint32
		f            *File
		verifyCRC    = !m.disableReadChecksum
		decodedBytes int
	)
	defer func() {
		if f != nil {
			m.releaseFileBorrow(f)
		}
	}()
	for i := 0; i < len(ptrs); {
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes >= maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		ptr := ptrs[i]
		if f == nil || ptr.FileID != fileID {
			if f != nil {
				m.releaseFileBorrow(f)
				f = nil
			}
			next, err := m.borrowFileFor(ptr.FileID)
			if err != nil {
				return nil, err
			}
			fileID = ptr.FileID
			f = next
		}
		runEnd := groupedRecordBatchRun(ptrs, i)
		if runEnd-i > 1 {
			var budget *groupedBatchBudget
			if maxDecodedBytes > 0 {
				budget = &groupedBatchBudget{
					baseIdx:         i,
					decodedBytes:    decodedBytes,
					maxDecodedBytes: maxDecodedBytes,
				}
			}
			handled := false
			var groupErr error
			if ok, err := f.readUnsafeAppendGroupedRecordBatchSinglePreadBounded(ptrs[i:runEnd], verifyCRC, dst[i:runEnd], budget); err != nil {
				groupErr = err
			} else if ok {
				handled = true
			}
			if !handled && groupErr == nil {
				if ok, err := f.readUnsafeAppendGroupedRecordBatchBounded(ptrs[i:runEnd], verifyCRC, dst[i:runEnd], budget); err != nil {
					groupErr = err
				} else if ok {
					handled = true
				}
			}
			if groupErr != nil {
				return nil, groupErr
			}
			if handled {
				if budget != nil {
					decodedBytes = budget.decodedBytes
					if budget.stopped {
						stopIdx := i + budget.written
						for k := stopIdx; k < len(dst); k++ {
							dst[k] = nil
						}
						return dst[:stopIdx], nil
					}
				}
				i = runEnd
				continue
			}
		}
		var err error
		dst[i], err = f.ReadUnsafeAppend(ptr, verifyCRC, dst[i][:0])
		if err != nil {
			return nil, err
		}
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes+len(dst[i]) > maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		decodedBytes += len(dst[i])
		i++
	}
	return dst, nil
}

// ReadRIDUnverified reads only record id metadata through the manager's
// registered segment handle, avoiding per-lookup file opens on hot paths.
func (m *Manager) ReadRIDUnverified(ptr page.ValuePtr) (uint64, error) {
	f, err := m.borrowFileFor(ptr.FileID)
	if err != nil {
		return 0, err
	}
	defer m.releaseFileBorrow(f)
	return f.ReadRIDUnverified(ptr)
}

// borrowFileFor resolves id and pins f.RefCount under m.mu.RLock so concurrent
// retirement reconciliation, zombie deletion, or Close cannot close/unmap f
// while a manager read is active. Every successful call must be paired with
// releaseFileBorrow.
func (m *Manager) borrowFileFor(id uint32) (*File, error) {
	m.mu.RLock()
	if m.closing {
		m.mu.RUnlock()
		return nil, &fileNotFoundError{id: id}
	}
	if f, ok := m.files[id]; ok {
		if f != nil && !f.closed.Load() && f.deletionAdmissions == 0 {
			f.RefCount.Add(1)
			m.mu.RUnlock()
			return f, nil
		}
		m.mu.RUnlock()
		return nil, &fileNotFoundError{id: id}
	}
	m.mu.RUnlock()
	if err := m.refreshDiscover(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	if !m.closing {
		if f, ok := m.files[id]; ok && f != nil && !f.closed.Load() && f.deletionAdmissions == 0 {
			f.RefCount.Add(1)
			m.mu.RUnlock()
			return f, nil
		}
	}
	m.mu.RUnlock()
	return nil, &fileNotFoundError{id: id}
}

// releaseFileBorrow releases a read borrow acquired via borrowFileFor. It holds
// only m.mu.RLock on the common path so concurrent readers never serialize, while
// remaining strictly linearized with exclusive m.mu.Lock transitions in Close,
// MarkZombie, and ReconcileRetiredSegments.
func (m *Manager) releaseFileBorrow(f *File) {
	if m == nil || f == nil {
		return
	}
	m.mu.RLock()
	refs := f.RefCount.Add(-1)
	if refs != 0 {
		m.mu.RUnlock()
		return
	}
	closing := m.closing
	zombie := f.IsZombie.Load()
	pendingRetired := !closing && !zombie && f.pendingRetiredReconcile.Load()
	m.mu.RUnlock()
	if closing {
		_ = m.finishTerminalFile(f)
		f.refundProducerMetadata()
		m.mu.Lock()
		owner, charge := m.detachTerminalMetadataLocked()
		m.mu.Unlock()
		if owner != nil {
			owner.RemovePending(charge)
		}
		return
	}
	if zombie {
		if err := m.deleteZombieFile(f); err != nil {
			m.recordReleaseDeleteError(err)
		}
		f.refundProducerMetadata()
		m.mu.Lock()
		owner, charge := m.detachTerminalMetadataLocked()
		m.mu.Unlock()
		if owner != nil {
			owner.RemovePending(charge)
		}
		return
	}
	if pendingRetired && f.pendingRetiredReconcile.CompareAndSwap(true, false) {
		if onReleased := m.onRetiredBorrowReleasedSnapshot(); onReleased != nil {
			onReleased(f.ID)
		}
	}
}

func (m *Manager) recordReleaseDeleteError(err error) {
	if m == nil || err == nil {
		return
	}
	m.mu.Lock()
	if m.closeErr == nil {
		m.closeReceipt.manager, m.closeReceipt.cause = m, err
		m.closeErr = &m.closeReceipt
		if m.producerMetadata != nil {
			m.producerMetadata.CleanupFailed()
		}
	}
	existing := m.closeErr
	m.mu.Unlock()
	if existing != nil && !errors.Is(existing, err) {
		log.Printf("valuelog: deferred zombie deletion after read borrow release failed: %v", err)
	}
}

// fileFor returns the tracked File without pinning a RefCount borrow. It is
// retained only for whitebox tests; manager read methods use borrowFileFor.
func (m *Manager) fileFor(id uint32) (*File, error) {
	m.mu.RLock()
	f, ok := m.files[id]
	m.mu.RUnlock()
	if ok {
		return f, nil
	}
	if err := m.refreshDiscover(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	f, ok = m.files[id]
	m.mu.RUnlock()
	if ok {
		return f, nil
	}
	return nil, &fileNotFoundError{id: id}
}

// Acquire increments the Set refcount (O(1)).
func (m *Manager) Acquire(set *Set) {
	if set != nil {
		set.RefCount.Add(1)
	}
}

// Release decrements the Set refcount and removes zombie files once unpinned.
func (m *Manager) Release(set *Set) error {
	if set == nil {
		return nil
	}
	if m == nil {
		return rootpublication.ErrResourceOwnership
	}
	refs := set.RefCount.Add(-1)
	if refs > 0 {
		return nil
	}
	if refs < 0 {
		return rootpublication.ErrResourceOwnership
	}
	set.releaseMu.Lock()
	defer set.releaseMu.Unlock()
	// This original containing borrow keeps Manager accounting alive while
	// the last Set clears its File aliases, including terminal Close paths.
	m.mu.Lock()
	m.wrapperBorrows.Add(1)
	m.mu.Unlock()
	var err error
	for id, f := range set.Files {
		// The Set no longer names this File before its final containing refund.
		delete(set.Files, id)
		err = errors.Join(err, m.releaseOriginalFileBorrow(f))
	}
	set.Files = nil
	m.ReleaseSnapshotWrapper()
	return err
}

// Both Set release and transient exact-handle capture consume the SAME
// original File reference through its existing terminal/deletion completion.
func (m *Manager) releaseOriginalFileBorrow(f *File) error {
	if f == nil {
		return rootpublication.ErrResourceOwnership
	}
	m.mu.Lock()
	refs := f.RefCount.Add(-1)
	closing := m.closing
	m.mu.Unlock()
	if refs < 0 {
		return rootpublication.ErrResourceOwnership
	}
	if refs != 0 {
		return nil
	}
	var err error
	if closing {
		err = m.finishTerminalFile(f)
	} else if f.IsZombie.Load() {
		err = m.deleteZombieFile(f)
	} else if f.pendingRetiredReconcile.Load() && f.pendingRetiredReconcile.CompareAndSwap(true, false) {
		if onReleased := m.onRetiredBorrowReleasedSnapshot(); onReleased != nil {
			onReleased(f.ID)
		}
	}
	// This method itself checks actual physical completion and live operands;
	// consumption of a reference is not a successful last physical Close.
	f.refundProducerMetadata()
	m.mu.Lock()
	owner, charge := m.detachTerminalMetadataLocked()
	m.mu.Unlock()
	if owner != nil {
		owner.RemovePending(charge)
	}
	return err
}

// startZombieRetry admits one owned worker per exact tracked zombie.
func (m *Manager) startZombieRetry(f *File) {
	if m == nil || f == nil {
		return
	}
	m.mu.Lock()
	if m.closing || m.files[f.ID] != f || f.RefCount.Load() != 0 || !f.IsZombie.Load() || !f.retryDeletePending.CompareAndSwap(false, true) {
		m.mu.Unlock()
		return
	}
	if m.retryStop == nil {
		m.retryStop = make(chan struct{})
	}
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	go func() { defer m.retryWorkers.Done(); m.retryZombieDelete(f) }()
}

func (m *Manager) waitZombieRetry(backoff time.Duration) bool {
	if m.retryWaitHook != nil {
		m.retryWaitHook()
	}
	m.mu.RLock()
	stop := m.retryStop
	m.mu.RUnlock()
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) retryZombieDelete(f *File) {
	if m == nil || f == nil {
		return
	}
	defer f.retryDeletePending.Store(false)

	backoff := 200 * time.Millisecond
	for {
		m.mu.Lock()
		cur, exists := m.files[f.ID]
		keepRetrying := !m.closing && exists && cur == f && f.RefCount.Load() == 0 && f.IsZombie.Load()
		identity := f.retirementIdentity
		if !keepRetrying {
			m.mu.Unlock()
			return
		}
		lease, leaseErr := m.stableDeleteLease(f)
		if errors.Is(leaseErr, ErrFilePinned) {
			m.mu.Unlock()
			// The conflict can be either an identity pin or a different identity
			// holding the pathname lease. Backoff handles both without spinning on
			// an already-ready per-identity pin channel.
			if !m.waitZombieRetry(backoff) {
				return
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
			continue
		}
		if leaseErr != nil {
			complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, leaseErr)
			m.mu.Unlock()
			if complete != nil {
				if err := complete(); err != nil {
					log.Printf("valuelog: retired zombie owner completion failed for %s: %v", f.Path, err)
				}
				return
			}
			log.Printf("valuelog: retry zombie delete gate failed for %s: %v", f.Path, reconcileErr)
			return
		}
		if err := validateRetirementPath(f, identity); err != nil {
			abortStableDeleteLease(lease)
			m.mu.Unlock()
			log.Printf("valuelog: retry zombie delete path validation failed for %s: %v", f.Path, err)
			return
		}

		f.deletionAdmissions++
		f.producerDeleteGuards.Add(1)
		m.mu.Unlock()
		if m.directDeleteAdmissionHook != nil {
			m.directDeleteAdmissionHook()
		}

		deleted, closeFile, removeErr := removeStableSegmentFileForRetirement(f, identity, runtime.GOOS != "windows")
		if deleted {
			syncErr := m.syncDeferredDeletion(f.Path)
			m.mu.Lock()
			// Admission must not observe registry retirement before owner detachment.
			commitStableDeleteLease(lease)
			var unobserveErr error
			var parent *os.File
			if cur, exists := m.files[f.ID]; exists && cur == f && f.RefCount.Load() == 0 && f.IsZombie.Load() {
				parent = m.forgetSegmentLocked(f)
				unobserveErr = m.unobserveStableFileLocked(f)
			}
			m.mu.Unlock()
			var closeErr error
			if closeFile != nil {
				closeErr = closeFile()
			}
			m.finishDeletionAdmission(f)
			if finishErr := m.finishOriginalDeletion(f, errors.Join(removeErr, closeErr, syncErr, unobserveErr), parent); finishErr != nil {
				log.Printf("valuelog: removed retired zombie %s with finalization error: %v", f.Path, finishErr)
			}
			if onRetired := m.onSegmentRetiredSnapshot(); onRetired != nil {
				onRetired(f.ID)
			}
			return
		} else if !isWindowsSharingViolationError(removeErr) {
			abortStableDeleteLease(lease)
			m.finishDeletionAdmission(f)
			log.Printf("valuelog: retry zombie delete failed for %s: %v", f.Path, removeErr)
			return
		}
		abortStableDeleteLease(lease)
		m.finishDeletionAdmission(f)

		if !m.waitZombieRetry(backoff) {
			return
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

func (m *Manager) MarkZombie(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return &fileNotFoundError{id: id}
	}
	if f.IsRemote() {
		m.mu.Unlock()
		return fmt.Errorf("%w: file_id=%d", ErrRemoteSegmentImmutable, id)
	}
	if _, parentToClose, err := m.prepareRetirementIdentityLocked(f); err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	if !f.IsZombie.Load() {
		m.retiredCount++
		f.IsZombie.Store(true)
	}
	m.mu.Unlock()
	f.dropReadCaches()
	return nil
}

// IsTrackedZombie reports retirement already admitted by this Manager. A
// zombie is absent from current Sets but can still belong to an older pinned
// Set; absence from current discovery must not authorize another manager to
// remove that original file.
func (m *Manager) IsTrackedZombie(id uint32) bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	file := m.files[id]
	return file != nil && file.IsZombie.Load()
}

// MarkZombieIfTracked marks id zombie when the manager still tracks it,
// including files that were already marked zombie by a previous cleanup pass.
func (m *Manager) MarkZombieIfTracked(id uint32) (tracked bool, newlyMarked bool, err error) {
	if m == nil {
		return false, false, nil
	}
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return false, false, nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return false, false, nil
	}
	if f.IsRemote() {
		m.mu.Unlock()
		return true, false, fmt.Errorf("%w: file_id=%d", ErrRemoteSegmentImmutable, id)
	}
	wasZombie := f.IsZombie.Load()
	if _, parentToClose, err := m.prepareRetirementIdentityLocked(f); err != nil {
		m.mu.Unlock()
		return true, false, errors.Join(err, closeRetirementParent(parentToClose))
	}
	if !wasZombie {
		m.retiredCount++
		f.IsZombie.Store(true)
	}
	m.mu.Unlock()
	f.dropReadCaches()
	return true, !wasZombie, nil
}

// EvictSegment closes and forgets a segment without deleting it from disk.
// This is useful when another component owns lifecycle/deletion.
func (m *Manager) EvictSegment(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if f.RefCount.Load() != 0 || f.deletionAdmissions != 0 {
		m.mu.Unlock()
		return &filePinnedError{id: id, op: "evict"}
	}
	m.retryWorkers.Add(1)
	// Exclude new Sets without removing original failed-cleanup discovery.
	f.closed.Store(true)
	m.mu.Unlock()
	defer m.retryWorkers.Done()
	return m.finishTerminalFile(f)
}

// RemapStats reports aggregate remap executions and tracked dead mappings.
func (m *Manager) RemapStats() (remaps uint64, deadMappings uint64) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		remaps += f.remapCount.Load()
		deadMappings += f.deadMappingsCount.Load()
	}
	return remaps, deadMappings
}

func valueLogFileSizeBestEffort(f *File) uint64 {
	if f == nil {
		return 0
	}
	if known := f.fileSize.Load(); known > 0 {
		return uint64(known)
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
		return uint64(len(data))
	}
	if f.Path != "" {
		if info, err := os.Stat(f.Path); err == nil && info.Size() > 0 {
			return uint64(info.Size())
		}
	}
	return 0
}

func valueLogFileSizeNoStat(f *File) uint64 {
	if f == nil {
		return 0
	}
	if known := f.fileSize.Load(); known > 0 {
		return uint64(known)
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
		return uint64(len(data))
	}
	return 0
}

// SizeBestEffort returns the current best-effort segment size in bytes.
// It prefers cached size/mmap metadata and only falls back to stat when needed.
func (f *File) SizeBestEffort() int64 {
	return int64(valueLogFileSizeBestEffort(f))
}

// SizeNoStat returns the cached or mapped segment size without issuing any
// filesystem stat syscall.
func (f *File) SizeNoStat() int64 {
	return int64(valueLogFileSizeNoStat(f))
}

// ZombieStats reports tracked zombie segments and their approximate byte totals.
// A zombie remains on disk until all snapshots release it (RefCount reaches 0).
func (m *Manager) ZombieStats() (segments uint64, bytes uint64, pinnedSegments uint64, pinnedBytes uint64, unpinnedSegments uint64, unpinnedBytes uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	for _, f := range m.files {
		if f == nil || !f.IsZombie.Load() {
			continue
		}
		segments++
		// Keep ZombieStats lock-friendly: avoid filesystem stats while the
		// manager lock is held and rely on cached segment sizes only.
		size := valueLogFileSizeNoStat(f)
		bytes += size
		if f.RefCount.Load() > 0 {
			pinnedSegments++
			pinnedBytes += size
			continue
		}
		unpinnedSegments++
		unpinnedBytes += size
	}
	m.mu.RUnlock()
	return segments, bytes, pinnedSegments, pinnedBytes, unpinnedSegments, unpinnedBytes
}

// MmapResidencyStats reports aggregate mmap residency split by segment type:
// current writable segments, sealed segments, and dead mappings/bytes.
func (m *Manager) MmapResidencyStats() (currentSegments uint64, currentBytes uint64, sealedSegments uint64, sealedBytes uint64, deadMappings uint64, deadBytes uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) > 0 {
			if f.currentWritable.Load() {
				currentSegments++
				currentBytes += uint64(len(data))
			} else {
				sealedSegments++
				sealedBytes += uint64(len(data))
			}
		}
		deadMappings += f.deadMappingsCount.Load()
		deadBytes += f.deadMappedBytes.Load()
	}
	return currentSegments, currentBytes, sealedSegments, sealedBytes, deadMappings, deadBytes
}

// SealedMapDeniedStats reports the total sealed-lazy-map deny count.
func (m *Manager) SealedMapDeniedStats() uint64 {
	byCount, byBytes := m.SealedMapDeniedByReasonStats()
	return byCount + byBytes
}

// SealedMapDeniedCount is an alias for SealedMapDeniedStats.
func (m *Manager) SealedMapDeniedCount() uint64 {
	return m.SealedMapDeniedStats()
}

// SealedMapDeniedByReasonStats reports sealed lazy-map denials split by budget:
// count-cap denials and byte-cap denials.
func (m *Manager) SealedMapDeniedByReasonStats() (countCap uint64, bytesCap uint64) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		if f == nil {
			continue
		}
		countCap += f.sealedMapDeniedByCount.Load()
		bytesCap += f.sealedMapDeniedByBytes.Load()
	}
	return countCap, bytesCap
}

func effectiveMappedFileBytes(f *File, data []byte) uint64 {
	if len(data) == 0 {
		return 0
	}
	mapped := uint64(len(data))
	if f == nil {
		return mapped
	}
	actual := f.fileSize.Load()
	if verified := f.verifiedFileSize.Load(); verified > actual {
		actual = verified
	}
	if actual <= 0 && f.File != nil {
		if info, err := f.File.Stat(); err == nil {
			if sz := info.Size(); sz > 0 {
				f.noteVerifiedFileSize(sz)
				actual = sz
			}
		}
	}
	if actual > 0 && uint64(actual) < mapped {
		return uint64(actual)
	}
	return mapped
}

// SealedMmapEvictionStats reports cumulative sealed lazy-mmap eviction and
// thrash-damping counters for this Manager.
func (m *Manager) SealedMmapEvictionStats() (evictions, madviseCalls, cooldownSkips, rateLimited uint64) {
	if m == nil {
		return 0, 0, 0, 0
	}
	return m.sealedMmapEvictions.Load(),
		m.sealedMmapMadviseCalls.Load(),
		m.sealedMmapCooldownSkips.Load(),
		m.sealedMmapRateLimited.Load()
}

func (m *Manager) sealedMmapClockNow() time.Time {
	if m != nil && m.sealedMmapNow != nil {
		return m.sealedMmapNow()
	}
	return time.Now()
}

func sealedMmapBucketIdx(fileID uint32) int {
	if isLeafLogFileID(fileID) {
		return 1
	}
	return 0
}

func (m *Manager) sealedMmapEntryActive(entry sealedMmapEvictCooldownEntry, fileID uint32, now time.Time) bool {
	if now.Before(entry.blockedUntil) {
		return true
	}
	if now.Before(entry.retryAfter) && entry.retryEpoch == m.sealedMmapClassEpoch[sealedMmapBucketIdx(fileID)].Load() {
		return true
	}
	return false
}

func (m *Manager) pruneSealedMmapCooldownsLocked(now time.Time) {
	for id, entry := range m.sealedMmapEvictCooldowns {
		if m.files[id] != entry.file {
			delete(m.sealedMmapEvictCooldowns, id)
			continue
		}
		if !m.sealedMmapEntryActive(entry, id, now) {
			delete(m.sealedMmapEvictCooldowns, id)
		}
	}
}

// ensureSealedMmapCooldownCapacityLocked keeps sealedMmapEvictCooldowns strictly
// bounded at defaultSealedMmapMaxCooldownEntries across all writer paths.
// Caller must hold m.mu and m.sealedMmapEvictMu.
func (m *Manager) ensureSealedMmapCooldownCapacityLocked(id uint32, now time.Time) bool {
	if _, exists := m.sealedMmapEvictCooldowns[id]; exists {
		return true
	}
	if len(m.sealedMmapEvictCooldowns) < defaultSealedMmapMaxCooldownEntries {
		return true
	}
	m.pruneSealedMmapCooldownsLocked(now)
	if len(m.sealedMmapEvictCooldowns) < defaultSealedMmapMaxCooldownEntries {
		return true
	}
	// All retained slots are active; do not exceed the cap.
	return false
}

func (m *Manager) sealedMmapOverflowActiveLocked(f *File, now time.Time, countCap, bytesCap int64) bool {
	idx := sealedMmapBucketIdx(f.ID)
	ov := m.sealedMmapOverflowRetry[idx]
	curEpoch := m.sealedMmapClassEpoch[idx].Load()
	if ov.countCap == countCap && ov.bytesCap == bytesCap && ov.retryEpoch == curEpoch && now.Before(ov.retryAfter) {
		return true
	}
	if ov.reserveOwner != f && ov.reserveCountCap == countCap && ov.reserveBytesCap == bytesCap &&
		ov.reserveEpoch == curEpoch && now.Before(ov.reserveRetryAfter) {
		return true
	}
	return false
}

// isSealedMmapEvictCooldownActiveTry is the nonblocking pre-lock bailout. If a
// cooldown writer currently holds sealedMmapEvictMu, it conservatively returns
// true so readers fall back to ReadAt without blocking.
func (m *Manager) isSealedMmapEvictCooldownActiveTry(f *File, now time.Time) bool {
	if m == nil || f == nil || !m.sealedMmapEvictCooldownEnabled.Load() {
		return false
	}
	if !m.sealedMmapEvictMu.TryRLock() {
		return true
	}
	countCap, bytesCap := f.sealedLazyMmapBudgetSnapshot()
	entry, ok := m.sealedMmapEvictCooldowns[f.ID]
	overflow := !ok && m.sealedMmapOverflowActiveLocked(f, now, countCap, bytesCap)
	m.sealedMmapEvictMu.RUnlock()
	if !ok {
		return overflow
	}
	if entry.file != f {
		return false
	}
	if entry.countCap != countCap || entry.bytesCap != bytesCap {
		return false
	}
	return m.sealedMmapEntryActive(entry, f.ID, now)
}

func (m *Manager) isSealedMmapEvictCooldownActive(f *File, now time.Time) bool {
	if m == nil || f == nil || !m.sealedMmapEvictCooldownEnabled.Load() {
		return false
	}
	countCap, bytesCap := f.sealedLazyMmapBudgetSnapshot()
	m.sealedMmapEvictMu.RLock()
	entry, ok := m.sealedMmapEvictCooldowns[f.ID]
	overflow := !ok && m.sealedMmapOverflowActiveLocked(f, now, countCap, bytesCap)
	m.sealedMmapEvictMu.RUnlock()
	if !ok {
		return overflow
	}
	if entry.file != f {
		return false
	}
	if entry.countCap != countCap || entry.bytesCap != bytesCap {
		return false
	}
	return m.sealedMmapEntryActive(entry, f.ID, now)
}

func (m *Manager) noteSealedMmapRateLimitedLocked(f *File, now time.Time, countCap, bytesCap int64, wait time.Duration) {
	m.noteSealedMmapRateLimitedForReserveLocked(f, now, countCap, bytesCap, wait, nil)
}

func (m *Manager) noteSealedMmapRateLimitedForReserveLocked(f *File, now time.Time, countCap, bytesCap int64, wait time.Duration, reserveOwner *File) {
	if m == nil || f == nil || wait <= 0 {
		return
	}
	idx := sealedMmapBucketIdx(f.ID)
	epoch := m.sealedMmapClassEpoch[idx].Load()
	m.sealedMmapEvictMu.Lock()
	if m.sealedMmapEvictCooldowns == nil {
		m.sealedMmapEvictCooldowns = make(map[uint32]sealedMmapEvictCooldownEntry)
	}
	entry, exists := m.sealedMmapEvictCooldowns[f.ID]
	if !m.ensureSealedMmapCooldownCapacityLocked(f.ID, now) {
		next := now.Add(wait)
		ov := &m.sealedMmapOverflowRetry[idx]
		if reserveOwner != nil {
			// Keep reservation-conflict overflow retries separate from the
			// owner's pacing deadline so a competing retry cannot block the
			// untracked reservation owner.
			if ov.reserveOwner != reserveOwner || ov.reserveCountCap != countCap || ov.reserveBytesCap != bytesCap ||
				ov.reserveEpoch != epoch || next.After(ov.reserveRetryAfter) {
				ov.reserveRetryAfter = next
				ov.reserveOwner = reserveOwner
				ov.reserveEpoch = epoch
				ov.reserveCountCap = countCap
				ov.reserveBytesCap = bytesCap
			}
		} else if ov.countCap != countCap || ov.bytesCap != bytesCap || ov.retryEpoch != epoch || next.After(ov.retryAfter) {
			ov.retryAfter = next
			ov.retryEpoch = epoch
			ov.countCap = countCap
			ov.bytesCap = bytesCap
		}
		m.sealedMmapEvictCooldownEnabled.Store(true)
		m.sealedMmapEvictMu.Unlock()
		return
	}
	if !exists || entry.file != f || entry.countCap != countCap || entry.bytesCap != bytesCap {
		entry = sealedMmapEvictCooldownEntry{
			file:     f,
			countCap: countCap,
			bytesCap: bytesCap,
		}
	}
	next := now.Add(wait)
	if entry.retryEpoch != epoch || next.After(entry.retryAfter) {
		entry.retryAfter = next
		entry.retryEpoch = epoch
	}
	m.sealedMmapEvictCooldowns[f.ID] = entry
	m.sealedMmapEvictCooldownEnabled.Store(true)
	m.sealedMmapEvictMu.Unlock()
}

func (m *Manager) noteSealedMmapAdmittedLocked(f *File, now time.Time, countCap, bytesCap int64) {
	if m == nil || f == nil {
		return
	}
	m.sealedMmapEvictMu.Lock()
	if m.sealedMmapEvictCooldowns == nil {
		m.sealedMmapEvictCooldowns = make(map[uint32]sealedMmapEvictCooldownEntry)
	}
	if !m.ensureSealedMmapCooldownCapacityLocked(f.ID, now) {
		m.sealedMmapEvictMu.Unlock()
		return
	}
	entry := m.sealedMmapEvictCooldowns[f.ID]
	if entry.file != f || entry.countCap != countCap || entry.bytesCap != bytesCap {
		entry = sealedMmapEvictCooldownEntry{
			file:     f,
			countCap: countCap,
			bytesCap: bytesCap,
		}
	}
	entry.blockedUntil = time.Time{}
	entry.retryAfter = time.Time{}
	entry.lastAdmit = now
	m.sealedMmapEvictCooldowns[f.ID] = entry
	m.sealedMmapEvictCooldownEnabled.Store(true)
	m.sealedMmapEvictMu.Unlock()
}

func (m *Manager) noteSealedMmapEvictedLocked(f *File, now time.Time, countCap, bytesCap int64) {
	if m == nil || f == nil {
		return
	}
	m.sealedMmapEvictMu.Lock()
	if m.sealedMmapEvictCooldowns == nil {
		m.sealedMmapEvictCooldowns = make(map[uint32]sealedMmapEvictCooldownEntry)
	}
	if !m.ensureSealedMmapCooldownCapacityLocked(f.ID, now) {
		m.sealedMmapEvictMu.Unlock()
		return
	}
	entry := m.sealedMmapEvictCooldowns[f.ID]
	if entry.file != f || entry.countCap != countCap || entry.bytesCap != bytesCap {
		entry = sealedMmapEvictCooldownEntry{
			file:     f,
			countCap: countCap,
			bytesCap: bytesCap,
		}
	}
	cooldown := defaultSealedMmapEvictCooldown
	if entry.cooldown > 0 {
		// If evicted again within 2x the prior cooldown of its last admission,
		// back off exponentially to extinguish steady-state thrashing. If it
		// stayed mapped long enough to amortize admission, reset to baseline.
		if !entry.lastAdmit.IsZero() && now.Sub(entry.lastAdmit) < 2*entry.cooldown {
			cooldown = entry.cooldown * 2
			if cooldown > defaultSealedMmapEvictMaxCooldown {
				cooldown = defaultSealedMmapEvictMaxCooldown
			}
		}
	}
	entry.cooldown = cooldown
	entry.blockedUntil = now.Add(cooldown)
	m.sealedMmapEvictCooldowns[f.ID] = entry
	m.sealedMmapEvictCooldownEnabled.Store(true)
	m.sealedMmapEvictMu.Unlock()
}

func (m *Manager) trackSealedMmapResidentLocked(f *File, bytes uint64) {
	if m == nil || f == nil {
		return
	}
	idx := sealedMmapBucketIdx(f.ID)
	cls := &m.sealedMmapResidency[idx]
	if cls.entries == nil {
		cls.entries = make(map[uint32]sealedMmapResidencyEntry)
	}
	if prev, ok := cls.entries[f.ID]; ok {
		if cls.bytes >= prev.bytes {
			cls.bytes -= prev.bytes
		} else {
			cls.bytes = 0
		}
	}
	cls.entries[f.ID] = sealedMmapResidencyEntry{file: f, bytes: bytes}
	cls.bytes += bytes
}

func (m *Manager) untrackSealedMmapResidentLocked(f *File) bool {
	if m == nil || f == nil {
		return false
	}
	idx := sealedMmapBucketIdx(f.ID)
	cls := &m.sealedMmapResidency[idx]
	prev, ok := cls.entries[f.ID]
	if !ok || prev.file != f {
		return false
	}
	delete(cls.entries, f.ID)
	if cls.bytes >= prev.bytes {
		cls.bytes -= prev.bytes
	} else {
		cls.bytes = 0
	}
	if len(cls.entries) == 0 {
		cls.entries = nil
		cls.bytes = 0
	}
	return true
}

func (m *Manager) refreshSealedMmapResidencyBytesLocked(bucketIdx int) bool {
	if m == nil || !m.sealedMmapResidencyDirty[bucketIdx].Load() {
		return false
	}
	m.sealedMmapResidencyDirty[bucketIdx].Store(false)
	cls := &m.sealedMmapResidency[bucketIdx]
	if len(cls.entries) == 0 {
		cls.bytes = 0
		return true
	}
	var total uint64
	for id, entry := range cls.entries {
		f := entry.file
		if f == nil || f.currentWritable.Load() || m.files[id] != f {
			delete(cls.entries, id)
			continue
		}
		data, _ := f.mmapData.Load().([]byte)
		if len(data) == 0 {
			delete(cls.entries, id)
			continue
		}
		b := effectiveMappedFileBytes(f, data)
		if b != entry.bytes {
			entry.bytes = b
			cls.entries[id] = entry
		}
		total += b
	}
	if len(cls.entries) == 0 {
		cls.entries = nil
		cls.bytes = 0
		return true
	}
	cls.bytes = total
	return true
}

func (m *Manager) noteSealedMmapDetachedLocked(f *File) {
	m.noteSealedMmapDetachedWithHintLocked(f, false)
}

func (m *Manager) noteSealedMmapDetachedWithHintLocked(f *File, hadSealedMmap bool) {
	if m == nil || f == nil {
		return
	}
	if m.untrackSealedMmapResidentLocked(f) {
		hadSealedMmap = true
	}
	if !hadSealedMmap && !f.currentWritable.Load() {
		if data, _ := f.mmapData.Load().([]byte); len(data) > 0 {
			hadSealedMmap = true
		}
	}
	if hadSealedMmap {
		m.sealedMmapClassEpoch[sealedMmapBucketIdx(f.ID)].Add(1)
	}
	m.clearSealedMmapCooldownLocked(f.ID)
}

func (m *Manager) clearSealedMmapCooldownLocked(fileID uint32) {
	if m == nil {
		return
	}
	for i := range m.sealedMmapPendingReserve {
		if m.sealedMmapPendingReserve[i].targetID == fileID {
			m.sealedMmapPendingReserve[i] = sealedMmapPendingReserve{}
		}
	}
	if !m.sealedMmapEvictCooldownEnabled.Load() {
		return
	}
	m.sealedMmapEvictMu.Lock()
	delete(m.sealedMmapEvictCooldowns, fileID)
	m.sealedMmapEvictMu.Unlock()
}

func (m *Manager) resetSealedMmapCooldownsLocked() {
	if m == nil {
		return
	}
	m.sealedMmapEvictMu.Lock()
	clear(m.sealedMmapEvictCooldowns)
	m.sealedMmapEvictCooldowns = nil
	m.sealedMmapOverflowRetry = [2]sealedMmapOverflowDeadline{}
	m.sealedMmapEvictCooldownEnabled.Store(false)
	m.sealedMmapEvictMu.Unlock()
	m.sealedMmapEvictBucket = [2]sealedMmapEvictRateBucket{}
	m.sealedMmapPendingReserve = [2]sealedMmapPendingReserve{}
}

func (m *Manager) activeSealedMmapReserveLocked(bucketIdx int, now time.Time, maxSegments int, maxBytes int64) *sealedMmapPendingReserve {
	res := &m.sealedMmapPendingReserve[bucketIdx]
	if res.target == nil {
		return nil
	}
	if !now.Before(res.expiresAt) || res.countCap != int64(maxSegments) || res.bytesCap != maxBytes || m.files[res.targetID] != res.target || res.target.currentWritable.Load() {
		*res = sealedMmapPendingReserve{}
		return nil
	}
	return res
}

func (m *Manager) setSealedMmapReserveLocked(bucketIdx int, target *File, now time.Time, maxSegments int, maxBytes int64, targetBytes uint64, targetMapped bool, mappedSealed int, mappedSealedBytes uint64, requirePriority bool) {
	res := &m.sealedMmapPendingReserve[bucketIdx]
	if res.target != nil && res.target != target && now.Before(res.expiresAt) &&
		res.countCap == int64(maxSegments) && res.bytesCap == maxBytes && m.files[res.targetID] == res.target {
		return
	}
	var reserveBytes uint64
	if maxBytes > 0 && targetBytes > 0 {
		limit := uint64(maxBytes)
		if mappedSealedBytes < limit {
			reserveBytes = limit - mappedSealedBytes
			if reserveBytes > targetBytes {
				reserveBytes = targetBytes
			}
		}
	}
	reserveSlots := 0
	if !targetMapped && mappedSealed < maxSegments {
		reserveSlots = 1
	}
	if !requirePriority && reserveBytes == 0 && reserveSlots == 0 {
		return
	}
	*res = sealedMmapPendingReserve{
		target:    target,
		targetID:  target.ID,
		bytes:     reserveBytes,
		slots:     reserveSlots,
		expiresAt: now.Add(defaultSealedMmapReserveTTL),
		countCap:  int64(maxSegments),
		bytesCap:  maxBytes,
	}
}

func (m *Manager) allowSealedLazyMmapLocked(target *File, targetSize int64) (bool, sealedLazyMmapDenyReason) {
	if m == nil || target == nil {
		return false, sealedLazyMmapDenyCountCap
	}
	targetIsLeaf := isLeafLogFileID(target.ID)
	maxSegments := MaxMappedSealedSegments
	maxBytes := MaxMappedSealedBytes
	bucketIdx := 0
	if targetIsLeaf {
		maxSegments = MaxMappedLeafSealedSegments
		maxBytes = MaxMappedLeafSealedBytes
		bucketIdx = 1
	}
	if maxSegments <= 0 {
		return false, sealedLazyMmapDenyCountCap
	}
	if target.currentWritable.Load() {
		return true, sealedLazyMmapDenyNone
	}
	now := m.sealedMmapClockNow()
	if m.isSealedMmapEvictCooldownActive(target, now) {
		m.sealedMmapCooldownSkips.Add(1)
		return false, sealedLazyMmapDenyNone
	}
	targetData, _ := target.mmapData.Load().([]byte)
	targetMapped := len(targetData) > 0
	targetEffectiveCurrent := effectiveMappedFileBytes(target, targetData)
	if targetMapped && m.files[target.ID] == target {
		m.trackSealedMmapResidentLocked(target, targetEffectiveCurrent)
	} else {
		m.untrackSealedMmapResidentLocked(target)
	}

	var targetBytes uint64
	if maxBytes > 0 {
		if targetSize > 0 {
			targetBytes = uint64(targetSize)
		}
		if targetBytes == 0 {
			if known := target.fileSize.Load(); known > 0 {
				targetBytes = uint64(known)
			} else if target.File != nil {
				if info, err := target.File.Stat(); err == nil {
					if sz := info.Size(); sz > 0 {
						targetBytes = uint64(sz)
						target.noteVerifiedFileSize(sz)
					}
				}
			}
		}
		if targetBytes > uint64(maxBytes) {
			return false, sealedLazyMmapDenyBytesCap
		}
	}

	cls := &m.sealedMmapResidency[bucketIdx]
	if maxBytes > 0 && m.refreshSealedMmapResidencyBytesLocked(bucketIdx) && targetMapped {
		if entry, ok := cls.entries[target.ID]; ok && entry.file == target {
			targetEffectiveCurrent = entry.bytes
		}
	}
	mappedSealed := len(cls.entries)
	mappedSealedBytes := cls.bytes

	activeRes := m.activeSealedMmapReserveLocked(bucketIdx, now, maxSegments, maxBytes)
	reservedSlots := 0
	var reservedBytes uint64
	if activeRes != nil && activeRes.target != target {
		reservedSlots = activeRes.slots
		reservedBytes = activeRes.bytes
	}

	wouldEvictOver := func(ms int, mb uint64) (bool, sealedLazyMmapDenyReason) {
		effMS := ms + reservedSlots
		effMB := mb + reservedBytes
		if !targetMapped && effMS >= maxSegments {
			return true, sealedLazyMmapDenyCountCap
		}
		if maxBytes > 0 && targetBytes > 0 {
			limit := uint64(maxBytes)
			if targetMapped {
				if targetBytes > targetEffectiveCurrent {
					projected := targetBytes
					if effMB > targetEffectiveCurrent {
						projected += effMB - targetEffectiveCurrent
					}
					if projected > limit {
						return true, sealedLazyMmapDenyBytesCap
					}
				}
			} else if effMB+targetBytes > limit {
				return true, sealedLazyMmapDenyBytesCap
			}
		}
		return false, sealedLazyMmapDenyNone
	}

	deferByReserve := func() (bool, sealedLazyMmapDenyReason) {
		wait := defaultSealedMmapEvictCooldown
		if rem := activeRes.expiresAt.Sub(now); rem > 0 && rem < wait {
			wait = rem
		}
		const minWait = 10 * time.Millisecond
		if wait < minWait {
			wait = minWait
		}
		m.noteSealedMmapRateLimitedForReserveLocked(target, now, int64(maxSegments), maxBytes, wait, activeRes.target)
		return false, sealedLazyMmapDenyNone
	}
	over, reason := wouldEvictOver(mappedSealed, mappedSealedBytes)
	if !over {
		if activeRes != nil && activeRes.target == target {
			m.sealedMmapPendingReserve[bucketIdx] = sealedMmapPendingReserve{}
		}
		m.noteSealedMmapAdmittedLocked(target, now, int64(maxSegments), maxBytes)
		return true, sealedLazyMmapDenyNone
	}
	// While a same-class paced admission holds a reservation, defer competing
	// eviction-requiring admissions so they cannot consume refill tokens and
	// starve the reservation owner.
	if activeRes != nil && activeRes.target != target {
		return deferByReserve()
	}

	type evictCandidate struct {
		file      *File
		hits      uint64
		bytes     uint64
		lastAdmit time.Time
	}
	type staleResidencyUpdate struct {
		file   *File
		bytes  uint64
		remove bool
	}
	candidates := make([]evictCandidate, 0, mappedSealed)
	var staleUpdates []staleResidencyUpdate
	collectCandidates := func(cooldownSnapshot map[uint32]sealedMmapEvictCooldownEntry) {
		for id, entry := range cls.entries {
			f := entry.file
			if f == nil || f.currentWritable.Load() || m.files[id] != f {
				staleUpdates = append(staleUpdates, staleResidencyUpdate{file: f, remove: true})
				continue
			}
			data, _ := f.mmapData.Load().([]byte)
			if len(data) == 0 {
				staleUpdates = append(staleUpdates, staleResidencyUpdate{file: f, remove: true})
				continue
			}
			entryBytes := effectiveMappedFileBytes(f, data)
			if entryBytes != entry.bytes {
				staleUpdates = append(staleUpdates, staleResidencyUpdate{file: f, bytes: entryBytes})
			}
			if f == target {
				continue
			}
			if deadMappingsCapExhausted(f.deadMappingsCount.Load(), len(data)) {
				continue
			}
			var lastAdmit time.Time
			if cooldownSnapshot != nil {
				if cd, ok := cooldownSnapshot[f.ID]; ok && cd.file == f {
					lastAdmit = cd.lastAdmit
				}
			}
			candidates = append(candidates, evictCandidate{
				file:      f,
				hits:      f.totalMmapReadHits(),
				bytes:     entryBytes,
				lastAdmit: lastAdmit,
			})
		}
	}
	if m.sealedMmapEvictCooldownEnabled.Load() {
		m.sealedMmapEvictMu.RLock()
		collectCandidates(m.sealedMmapEvictCooldowns)
		m.sealedMmapEvictMu.RUnlock()
	} else {
		collectCandidates(nil)
	}
	if len(staleUpdates) > 0 {
		for _, u := range staleUpdates {
			if u.remove {
				m.untrackSealedMmapResidentLocked(u.file)
			} else {
				m.trackSealedMmapResidentLocked(u.file, u.bytes)
			}
		}
		mappedSealed = len(cls.entries)
		mappedSealedBytes = cls.bytes
		if over, reason = wouldEvictOver(mappedSealed, mappedSealedBytes); !over {
			if activeRes != nil && activeRes.target == target {
				m.sealedMmapPendingReserve[bucketIdx] = sealedMmapPendingReserve{}
			}
			m.noteSealedMmapAdmittedLocked(target, now, int64(maxSegments), maxBytes)
			return true, sealedLazyMmapDenyNone
		}
	}
	if len(candidates) == 0 {
		return false, reason
	}
	bucket := &m.sealedMmapEvictBucket[bucketIdx]
	var needed int
	recordRateLimit := func(need float64) (bool, sealedLazyMmapDenyReason) {
		wait := bucket.deficitWait(now, need)
		if wait <= 0 {
			wait = time.Duration(math.Ceil(float64(time.Second) / defaultSealedMmapEvictRefillPerSec))
		}
		if res := &m.sealedMmapPendingReserve[bucketIdx]; res.target == target {
			if nextExp := now.Add(wait + defaultSealedMmapReserveTTL); nextExp.After(res.expiresAt) {
				res.expiresAt = nextExp
			}
		} else if needed > 1 && (activeRes == nil || activeRes.target == nil) {
			// Give a feasible multi-victim admission bounded priority even when
			// preflight defers before retiring its first victim so single-victim
			// competitors cannot consume every refilled token.
			m.setSealedMmapReserveLocked(bucketIdx, target, now, maxSegments, maxBytes, targetBytes, targetMapped, mappedSealed, mappedSealedBytes, true)
			if res := &m.sealedMmapPendingReserve[bucketIdx]; res.target == target {
				if nextExp := now.Add(wait + defaultSealedMmapReserveTTL); nextExp.After(res.expiresAt) {
					res.expiresAt = nextExp
				}
			}
		}
		m.noteSealedMmapRateLimitedLocked(target, now, int64(maxSegments), maxBytes, wait)
		m.sealedMmapRateLimited.Add(1)
		return false, sealedLazyMmapDenyNone
	}
	// Fast path when no eviction token is available: preserve feasibility,
	// retry timing, and multi-victim priority with O(N) selection instead of
	// sorting the full candidate slice under m.mu.
	if !bucket.canConsume(now, 1) {
		var totalEvictBytes uint64
		coldIdx := 0
		for i := range candidates {
			totalEvictBytes += candidates[i].bytes
			if i > 0 {
				ci, cc := &candidates[i], &candidates[coldIdx]
				if ci.hits < cc.hits || (ci.hits == cc.hits && (ci.lastAdmit.Before(cc.lastAdmit) || (ci.lastAdmit.Equal(cc.lastAdmit) && ci.file.ID < cc.file.ID))) {
					coldIdx = i
				}
			}
		}
		remSegs := mappedSealed - len(candidates)
		if remSegs < 0 {
			remSegs = 0
		}
		var remBytes uint64
		if mappedSealedBytes > totalEvictBytes {
			remBytes = mappedSealedBytes - totalEvictBytes
		}
		if stillOver, stillReason := wouldEvictOver(remSegs, remBytes); stillOver {
			return false, stillReason
		}
		oneRemSegs := mappedSealed
		if oneRemSegs > 0 {
			oneRemSegs--
		}
		var oneRemBytes uint64
		if mappedSealedBytes > candidates[coldIdx].bytes {
			oneRemBytes = mappedSealedBytes - candidates[coldIdx].bytes
		}
		if stillOver, _ := wouldEvictOver(oneRemSegs, oneRemBytes); stillOver {
			needed = 2
		} else {
			needed = 1
		}
		return recordRateLimit(1)
	}
	// Pick coldest sealed segment first; break hit-count ties by oldest
	// admission (LRU) instead of lowest file ID to avoid scan-order lockstep
	// thrashing after restart.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].hits != candidates[j].hits {
			return candidates[i].hits < candidates[j].hits
		}
		ti, tj := candidates[i].lastAdmit, candidates[j].lastAdmit
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return candidates[i].file.ID < candidates[j].file.ID
	})

	// Estimate minimum evictions required before retiring any victim so we do
	// not perform wasted partial evictions when paced or under-capacity.
	simSegments := mappedSealed
	simBytes := mappedSealedBytes
	for i := range candidates {
		if stillOver, _ := wouldEvictOver(simSegments, simBytes); !stillOver {
			break
		}
		if simSegments > 0 {
			simSegments--
		}
		if simBytes >= candidates[i].bytes {
			simBytes -= candidates[i].bytes
		} else {
			simBytes = 0
		}
		needed++
	}
	if stillOver, stillReason := wouldEvictOver(simSegments, simBytes); stillOver {
		return false, stillReason
	}
	// When an admission fits within the burst cap, require all needed tokens up
	// front to avoid wasted partial evictions. When it legitimately requires
	// more than one full burst (e.g. a large value segment replacing many small
	// ones), allow paced batches so retries make monotonic progress while
	// keeping the live budget enforced before publishing the target.
	if float64(needed) <= defaultSealedMmapEvictBurst {
		if !bucket.canConsume(now, float64(needed)) {
			return recordRateLimit(float64(needed))
		}
	} else if !bucket.canConsume(now, 1) {
		return recordRateLimit(1)
	}

	retiredAny := false
	for i := range candidates {
		over, reason = wouldEvictOver(mappedSealed, mappedSealedBytes)
		if !over {
			if activeRes != nil && activeRes.target == target {
				m.sealedMmapPendingReserve[bucketIdx] = sealedMmapPendingReserve{}
			}
			m.noteSealedMmapAdmittedLocked(target, now, int64(maxSegments), maxBytes)
			return true, sealedLazyMmapDenyNone
		}
		if !bucket.canConsume(now, 1) {
			if retiredAny || (activeRes != nil && activeRes.target == target) {
				m.setSealedMmapReserveLocked(bucketIdx, target, now, maxSegments, maxBytes, targetBytes, targetMapped, mappedSealed, mappedSealedBytes, false)
			}
			return recordRateLimit(1)
		}
		victim := candidates[i].file
		victim.remapMu.Lock()
		retired, madvised := victim.retirePersistentMmapToDeadLockedTracked()
		victim.remapMu.Unlock()
		if !retired {
			continue
		}
		m.untrackSealedMmapResidentLocked(victim)
		retiredAny = true
		bucket.consume(now, 1)
		m.sealedMmapEvictions.Add(1)
		if madvised {
			m.sealedMmapMadviseCalls.Add(1)
		}
		m.noteSealedMmapEvictedLocked(victim, now, int64(maxSegments), maxBytes)
		mappedSealed = len(cls.entries)
		mappedSealedBytes = cls.bytes
	}
	if over, reason = wouldEvictOver(mappedSealed, mappedSealedBytes); over {
		return false, reason
	}
	if activeRes != nil && activeRes.target == target {
		m.sealedMmapPendingReserve[bucketIdx] = sealedMmapPendingReserve{}
	}
	m.noteSealedMmapAdmittedLocked(target, now, int64(maxSegments), maxBytes)
	return true, sealedLazyMmapDenyNone
}

func (m *Manager) allowDemotedCurrentMmapLocked(target *File, nextCurrentID uint32) bool {
	if m == nil || target == nil {
		return false
	}
	targetIsLeaf := isLeafLogFileID(target.ID)
	maxSegments := MaxMappedSealedSegments
	maxBytes := MaxMappedSealedBytes
	bucketIdx := 0
	if targetIsLeaf {
		maxSegments = MaxMappedLeafSealedSegments
		maxBytes = MaxMappedLeafSealedBytes
		bucketIdx = 1
	}
	if maxSegments <= 0 {
		return false
	}
	if maxBytes > 0 {
		m.refreshSealedMmapResidencyBytesLocked(bucketIdx)
	}
	cls := &m.sealedMmapResidency[bucketIdx]
	mappedSealed := len(cls.entries)
	mappedSealedBytes := cls.bytes
	// Exclude target (if already tracked) and nextCurrentID (which is being
	// promoted and may not have set currentWritable=true yet).
	if entry, ok := cls.entries[target.ID]; ok && entry.file == target {
		if mappedSealed > 0 {
			mappedSealed--
		}
		if mappedSealedBytes >= entry.bytes {
			mappedSealedBytes -= entry.bytes
		} else {
			mappedSealedBytes = 0
		}
	}
	if nextCurrentID != 0 && nextCurrentID != target.ID && sealedMmapBucketIdx(nextCurrentID) == bucketIdx {
		if entry, ok := cls.entries[nextCurrentID]; ok && entry.file != target {
			if mappedSealed > 0 {
				mappedSealed--
			}
			if mappedSealedBytes >= entry.bytes {
				mappedSealedBytes -= entry.bytes
			} else {
				mappedSealedBytes = 0
			}
		}
	}
	if activeRes := m.activeSealedMmapReserveLocked(bucketIdx, m.sealedMmapClockNow(), maxSegments, maxBytes); activeRes != nil && activeRes.target != target {
		mappedSealed += activeRes.slots
		mappedSealedBytes += activeRes.bytes
	}
	targetData, _ := target.mmapData.Load().([]byte)
	targetMapped := len(targetData) > 0
	projectedMappedSealed := mappedSealed
	if targetMapped {
		projectedMappedSealed++
	}
	if projectedMappedSealed > maxSegments {
		return false
	}
	if maxBytes > 0 {
		if target.File != nil {
			if info, err := target.File.Stat(); err == nil {
				if sz := info.Size(); sz > 0 {
					target.noteVerifiedFileSize(sz)
				}
			}
		}
		targetBytes := effectiveMappedFileBytes(target, targetData)
		limit := uint64(maxBytes)
		if mappedSealedBytes+targetBytes > limit {
			return false
		}
	}
	return true
}

func (m *Manager) MmapReadStats() (hits uint64, missesOutOfRange uint64, missesNoMapping uint64, missesDeadMappingCap uint64, fallbacksReadAt uint64) {
	if m == nil {
		return 0, 0, 0, 0, 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, f := range m.files {
		hits += f.totalMmapReadHits()
		missesOutOfRange += f.mmapReadMissOutOfRange.Load()
		missesNoMapping += f.mmapReadMissNoMapping.Load()
		missesDeadMappingCap += f.mmapReadMissDeadMappingCap.Load()
		fallbacksReadAt += f.mmapReadFallbackReadAt.Load()
	}
	return hits, missesOutOfRange, missesNoMapping, missesDeadMappingCap, fallbacksReadAt
}

func (m *Manager) TemplateDefCacheStats() (hits, misses uint64, entries, capacity int) {
	if m == nil {
		return 0, 0, 0, 0
	}
	m.mu.RLock()
	cache := m.templateDefCache
	m.mu.RUnlock()
	if cache == nil {
		return 0, 0, 0, 0
	}
	return cache.Stats()
}

func (m *Manager) GroupedFrameCacheStats() (hits, misses uint64, entries, capacity int) {
	stats := m.GroupedFrameCacheDetailedStats()
	return stats.Hits, stats.Misses, stats.Entries, stats.Capacity
}

func (m *Manager) GroupedFrameCacheDetailedStats() GroupedFrameCacheStats {
	if m == nil {
		return GroupedFrameCacheStats{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var stats GroupedFrameCacheStats
	for _, f := range m.files {
		stats.add(f.groupedFrameCacheDetailedStats())
	}
	if m.groupedFrameCacheBudget != nil {
		stats.RetainedBytes = m.groupedFrameCacheBudget.retainedBytes()
		stats.BudgetBytes = m.groupedFrameCacheBudget.budgetBytes()
	}
	return stats
}

func (m *Manager) DecodeScratchStats() DecodeScratchStats {
	stats := DecodeScratchStatsSnapshot()
	if m == nil {
		return stats
	}
	m.mu.RLock()
	files := make([]*File, 0, len(m.files))
	for _, f := range m.files {
		files = append(files, f)
	}
	m.mu.RUnlock()
	for _, f := range files {
		f.addDecodeScratchStats(&stats)
	}
	return stats
}

func (m *Manager) RemoveSegment(id uint32) error {
	return m.RemoveSegmentExpectedIdentity(id, rootpublication.StableIdentity{})
}

// RemoveSegmentExpectedIdentity removes id only when the manager-observed
// physical identity matches expected. A zero expected identity preserves the
// ordinary RemoveSegment behavior.
func (m *Manager) RemoveSegmentExpectedIdentity(id uint32, expected rootpublication.StableIdentity) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	if f.RefCount.Load() != 0 {
		m.mu.Unlock()
		return &filePinnedError{id: id, op: "remove"}
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	if expected != (rootpublication.StableIdentity{}) && !rootpublication.SamePhysicalIdentity(expected, identity) {
		m.mu.Unlock()
		return fmt.Errorf("%w: value-log file id %d identity changed", rootpublication.ErrResourceConflict, id)
	}
	lease, err := m.stableDeleteLease(f)
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			return complete()
		}
		return reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	return m.finishDirectSegmentDeletion(f, identity, lease)
}

// RemoveSegmentIfUnpinned removes a tracked segment only when no live snapshot
// pins it. It returns false with no error when the segment is absent or still
// pinned.
func (m *Manager) RemoveSegmentIfUnpinned(id uint32) (bool, error) {
	if m == nil {
		return false, nil
	}
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return false, nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return false, nil
	}
	if f.RefCount.Load() != 0 {
		m.mu.Unlock()
		return false, nil
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return false, errors.Join(err, closeRetirementParent(parentToClose))
	}
	lease, err := m.stableDeleteLease(f)
	if errors.Is(err, ErrFilePinned) {
		m.mu.Unlock()
		if f.IsZombie.Load() {
			m.startZombieRetry(f)
		}
		return false, nil
	}
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			// This owner observes an already absent file, not a new unlink.
			return false, complete()
		}
		return false, reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return false, err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	// Preserve the admitted-attempt result even when physical removal fails.
	return true, m.finishDirectSegmentDeletion(f, identity, lease)
}

// RemoveUnpinnedZombies synchronously removes any tracked zombie segments that
// currently have zero snapshot references and no remaining stable-pin blockers.
// Zombies still pinned by another live Snapshot or identity pin are left
// untouched without blocking. If a concurrent deletion worker has already
// admitted a zombie, RemoveUnpinnedZombies waits for that bounded unlink
// attempt to complete so callers observe the completed unlink on return.
func (m *Manager) RemoveUnpinnedZombies() error {
	if m == nil || m.closingAtomic.Load() {
		return nil
	}
	m.mu.Lock()
	if m.closing || m.retiredCount == 0 {
		m.mu.Unlock()
		return nil
	}
	var candidates []uint32
	var inFlight []chan struct{}
	for id, f := range m.files {
		if f == nil || !f.IsZombie.Load() || f.RefCount.Load() != 0 {
			continue
		}
		if f.deletionAdmissions > 0 {
			if f.deletionDone == nil {
				f.deletionDone = make(chan struct{})
			}
			inFlight = append(inFlight, f.deletionDone)
			continue
		}
		candidates = append(candidates, id)
	}
	m.mu.Unlock()

	var firstErr error
	for _, id := range candidates {
		removed, err := m.RemoveSegmentIfUnpinned(id)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if removed {
			continue
		}
		// If a racing retry worker admitted deletion between our snapshot and
		// RemoveSegmentIfUnpinned, await that bounded unlink so it finishes
		// before RemoveUnpinnedZombies returns.
		m.mu.Lock()
		if !m.closing {
			if f := m.files[id]; f != nil && f.IsZombie.Load() && f.RefCount.Load() == 0 && f.deletionAdmissions > 0 {
				if f.deletionDone == nil {
					f.deletionDone = make(chan struct{})
				}
				inFlight = append(inFlight, f.deletionDone)
			}
		}
		m.mu.Unlock()
	}
	for _, done := range inFlight {
		<-done
	}
	if len(inFlight) > 0 && !m.closingAtomic.Load() {
		// Re-check once in case an awaited worker aborted a transient attempt
		// on a segment that is now unpinned.
		m.mu.Lock()
		var retryIDs []uint32
		if !m.closing && m.retiredCount > 0 {
			for id, f := range m.files {
				if f != nil && f.IsZombie.Load() && f.RefCount.Load() == 0 && f.deletionAdmissions == 0 {
					retryIDs = append(retryIDs, id)
				}
			}
		}
		m.mu.Unlock()
		for _, id := range retryIDs {
			if _, err := m.RemoveSegmentIfUnpinned(id); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// RemoveSegmentForce removes a segment without refcount checks.
// Intended for recovery cleanup before any snapshots are live.
func (m *Manager) RemoveSegmentForce(id uint32) error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return nil
	}
	f, ok := m.files[id]
	if !ok {
		m.mu.Unlock()
		return nil
	}
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(f)
	if err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	lease, err := m.stableDeleteLease(f)
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(f, err)
		m.mu.Unlock()
		if complete != nil {
			return complete()
		}
		return reconcileErr
	}
	if err := validateRetirementPath(f, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return err
	}
	m.retainSegmentForDeletionLocked(f)
	m.retryWorkers.Add(1)
	m.mu.Unlock()
	return m.finishDirectSegmentDeletion(f, identity, lease)
}

// Fault injection wraps the supplied operation; stable deletion supplies its
// exact-root removal rather than reopening the diagnostic pathname.
var removeSegmentPath = func(path string, remove func(string) error) error { return remove(path) }

func segmentNamespaceResource(path string) durabilitycut.Resource {
	if filepath.Base(filepath.Dir(filepath.Clean(path))) == "leaf_vlog" {
		return durabilitycut.ResourceOuterLeaf
	}
	return durabilitycut.ResourceValueLog
}

func removeSegmentFileOnce(path string) (bool, error) {
	err := removeSegmentPath(path, os.Remove)
	if err == nil {
		return true, durabilitycut.EmitNamespace(durabilitycut.NamespaceUnlink, segmentNamespaceResource(path), filepath.Dir(path), path, "")
	}
	if os.IsNotExist(err) {
		return true, nil
	}
	return false, err
}

func removeSegmentFileWithRetry(path string) (bool, error) {
	const attempts = 40
	backoff := 25 * time.Millisecond
	var lastErr error
	for i := 0; i < attempts; i++ {
		removed, err := removeSegmentFileOnce(path)
		if removed {
			return true, err
		}
		if err == nil {
			return false, nil
		}
		lastErr = err
		// On non-Windows, or on the final retry attempt, stop retrying.
		if runtime.GOOS != "windows" || i >= attempts-1 {
			break
		}
		if !isWindowsSharingViolationError(err) {
			break
		}
		time.Sleep(backoff)
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
	}
	return false, lastErr
}

func removeSegmentFileOnceStable(path string, identity rootpublication.StableIdentity, stable bool, parent *os.File) (bool, error) {
	if stable {
		return removeStableSegmentFileOnce(path, identity, parent)
	}
	return removeSegmentFileOnce(path)
}

func removeSegmentFileWithRetryStable(path string, identity rootpublication.StableIdentity, parent *os.File) (bool, error) {
	const attempts = 40
	backoff := 25 * time.Millisecond
	var lastErr error
	for i := 0; i < attempts; i++ {
		removed, err := removeSegmentFileOnceStable(path, identity, true, parent)
		if removed {
			return true, err
		}
		if err == nil {
			return false, nil
		}
		lastErr = err
		if runtime.GOOS != "windows" || i >= attempts-1 || !isWindowsSharingViolationError(err) {
			break
		}
		time.Sleep(backoff)
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
	}
	return false, lastErr
}

func isWindowsSharingViolationError(err error) bool {
	if runtime.GOOS != "windows" || err == nil {
		return false
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) && pathErr.Err != nil {
		err = pathErr.Err
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sharing violation") || strings.Contains(msg, "used by another process")
}

type segmentInfo struct {
	id   uint32
	path string
}

func listSegments(dir string) ([]segmentInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	segments := make([]segmentInfo, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		const prefix = "value-"
		const suffix = ".log"
		if len(name) <= len(prefix)+len(suffix) || !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
			continue
		}
		var (
			id uint32
			ok bool
		)
		core := name[len(prefix) : len(name)-len(suffix)]
		if len(core) == 0 {
			continue
		}
		if core[0] == 'l' {
			laneSeq := core[1:]
			dash := strings.IndexByte(laneSeq, '-')
			if dash <= 0 || dash >= len(laneSeq)-1 {
				continue
			}
			lane, err := strconv.ParseUint(laneSeq[:dash], 10, 32)
			if err != nil {
				continue
			}
			seq, err := strconv.ParseUint(laneSeq[dash+1:], 10, 32)
			if err != nil {
				continue
			}
			id, err = EncodeFileID(uint32(lane), uint32(seq))
			ok = err == nil
		} else {
			seq, parseErr := strconv.ParseUint(core, 10, 32)
			if parseErr != nil {
				continue
			}
			if seq > maxSegmentSeq {
				// Legacy segments use raw seq; skip ones that would collide with lane-encoded IDs.
				continue
			}
			id = page.ValueLogFileID(uint32(seq))
			ok = true
		}
		if !ok {
			continue
		}

		segments = append(segments, segmentInfo{
			id:   id,
			path: filepath.Join(dir, name),
		})
	}

	sort.Slice(segments, func(i, j int) bool {
		return segments[i].id < segments[j].id
	})
	return segments, nil
}
