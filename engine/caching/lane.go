package caching

import (
	"fmt"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type lane struct {
	id int
	// vlogGenerationClass tags lane role for generational placement.
	// 0=hot, 1=warm, 2=cold.
	vlogGenerationClass uint8

	wal            commitWriter
	walPath        string
	walSeq         int
	walMu          sync.Mutex
	walCh          chan walWriteRequest
	walFastMu      sync.Mutex
	walFastCond    *sync.Cond
	walFastQueue   []walFastItem
	walFastHead    int
	walFastStarted bool
	walFastClosed  bool
	walLiveBytes   atomic.Int64
	walClosedBytes atomic.Int64
	walClosedSizes map[string]int64
	// walCoalesceSeq is protected by walMu and groups adjacent unsynced
	// inline point records into one recovery commit-fence sequence.
	walCoalesceSeq           uint64
	walZeroInlineKeyProvider zeroInlineBatchKeyProvider

	vlog                           valueWriter
	vlogPath                       string
	vlogSeq                        int
	vlogSeqAtomic                  atomic.Int32
	vlogRetainedPath               string
	vlogModeWriter                 valueWriter
	vlogModeSet                    bool
	vlogMode                       vlogCompressionWriteMode
	vlogBlockCodec                 valuelog.BlockCodec
	vlogCaps                       vlogWriterCaps
	vlogMu                         sync.Mutex
	vlogCh                         chan vlogWriteRequest
	vlogWorkers                    int
	vlogWriterMu                   sync.Mutex
	vlogWriterEnabled              bool
	vlogWriterStarted              atomic.Bool
	vlogWriterClosed               bool
	vlogPrepCh                     chan vlogDictPrepareTask
	vlogPrepWorkers                int
	vlogPrepMaxWorkers             int
	vlogPrepClosed                 bool
	vlogPrepMu                     sync.Mutex
	vlogDictBytesMu                sync.RWMutex
	vlogDictBytes                  map[uint64][]byte
	vlogCompressionSelector        *vlogCompressionSelector
	vlogBlockRatioBits             [vlogBlockCodecCount]atomic.Uint64
	vlogBlockRatioSamples          [vlogBlockCodecCount]atomic.Uint64
	vlogBlockKCount                [vlogBlockCodecCount]atomic.Uint64
	vlogBlockKSum                  [vlogBlockCodecCount]atomic.Uint64
	vlogBlockKMax                  [vlogBlockCodecCount]atomic.Uint64
	vlogBlockKBuckets              [vlogBlockCodecCount][vlogBlockKBucketCount]atomic.Uint64
	vlogWriteModeRawBytes          [vlogCompressionWriteModeCount]atomic.Uint64
	vlogWriteModeStoredBytes       [vlogCompressionWriteModeCount]atomic.Uint64
	vlogWriteModeFrames            [vlogCompressionWriteModeCount]atomic.Uint64
	vlogWriteModeBucketRawBytes    [vlogCompressionWriteModeCount][vlogPayloadBucketCount]atomic.Uint64
	vlogWriteModeBucketStoredBytes [vlogCompressionWriteModeCount][vlogPayloadBucketCount]atomic.Uint64
	vlogWriteModeBucketFrames      [vlogCompressionWriteModeCount][vlogPayloadBucketCount]atomic.Uint64
	vlogPayloadKindRawBytes        [vlogPayloadKindCount]atomic.Uint64
	vlogPayloadKindStoredBytes     [vlogPayloadKindCount]atomic.Uint64
	vlogPayloadKindFrames          [vlogPayloadKindCount]atomic.Uint64
	vlogPayloadSplitRawBytes       [vlogPayloadSplitKindCount]atomic.Uint64
	vlogPayloadSplitStoredBytes    [vlogPayloadSplitKindCount]atomic.Uint64
	vlogPayloadSplitRecords        [vlogPayloadSplitKindCount]atomic.Uint64
	vlogOuterLeafCodecRawBytes     [vlogOuterLeafCodecKindCount]atomic.Uint64
	vlogOuterLeafCodecStoredBytes  [vlogOuterLeafCodecKindCount]atomic.Uint64
	vlogOuterLeafCodecFrames       [vlogOuterLeafCodecKindCount]atomic.Uint64
	vlogQueueing                   atomic.Bool
	vlogQueueEnqueued              atomic.Uint64
	vlogQueueLagCount              atomic.Uint64
	vlogQueueLagTotalNs            atomic.Uint64
	vlogQueueLagMaxNs              atomic.Uint64
	vlogQueueLagBuckets            [vlogQueueLagBucketCount]atomic.Uint64
	vlogQueueDepthSamples          atomic.Uint64
	vlogQueueDepthSum              atomic.Uint64
	vlogQueueDepthMax              atomic.Uint64
	vlogQueueDepthLast             atomic.Uint64
	vlogQueuePositiveRunMax        atomic.Uint64
	vlogQueueDriftLastDepth        int
	vlogQueueDriftLastAtNs         int64
	vlogQueueDriftCurrentNs        uint64
	vlogDirty                      atomic.Bool
	vlogSyncPending                atomic.Bool
	// The materialization-sync certificate is protected by vlogMu. It is only
	// reusable while this lane's sync reservation remains held and the active
	// append-only writer still has the same file and size.
	vlogMaterializationSyncValid  bool
	vlogMaterializationSyncFileID uint32
	vlogMaterializationSyncSeq    int
	vlogMaterializationSyncSize   int64
	// Deferred rotation sync state (protected by vlogMu; mirrored in
	// vlogDeferredRotationSyncPending so clean-lane guards stay independent of
	// active-writer vlogDirty/vlogSyncPending). Used under externalCommandWAL
	// when rotation defers segment/directory fsync until the next durability
	// boundary (checkpoint, Sync, or external-ref sync).
	vlogUnsyncedRotatedPaths        map[uint32]string
	vlogDirSyncPending              bool
	vlogDeferredRotationSyncPending atomic.Bool
	backendReadDirtySeq             atomic.Uint64
	backendReadFlushedSeq           atomic.Uint64
	vlogLiveBytes                   atomic.Int64
	vlogClosedBytes                 atomic.Int64
	vlogClosedSizes                 map[string]int64
	vlogCreatedSegments             []laneValueLogSegment
	// inFlightValueLogMu is a strict leaf lock protecting inFlightValueLogRefs
	// for pointers appended to this lane's value log before they are recorded in
	// a mutable memtable shard.
	inFlightValueLogMu   sync.Mutex
	inFlightValueLogRefs map[uint32]int32

	// Observability counters for diagnosing pathological lane shapes (e.g. huge l0).
	// These are incremented on segment rotation and allow distinguishing useful
	// rotations from "idle" rotations that produced no bytes.
	vlogRotateTotal         atomic.Uint64
	vlogRotateIdleTotal     atomic.Uint64
	nativeRootAppendCalls   atomic.Uint64
	nativeRootAppendRecords atomic.Uint64
	nativeRootAppendBytes   atomic.Uint64
	nativeRootAppendWallNs  atomic.Uint64
	nativeRootAppendErrors  atomic.Uint64

	leafLogAppendCalls      atomic.Uint64
	leafLogAppendPages      atomic.Uint64
	leafLogAppendBytes      atomic.Uint64
	leafLogAppendLockWaitNs atomic.Uint64
	leafLogAppendLockHoldNs atomic.Uint64
	leafLogAppendErrors     atomic.Uint64

	syncing atomic.Bool
}

type laneValueLogSegment struct {
	path   string
	fileID uint32
}

const (
	vlogGenerationClassHot uint8 = iota
	vlogGenerationClassWarm
	vlogGenerationClassCold
)

const leafLogLaneID = valuelog.ReservedLeafLogLaneID

func commitLogName(laneID, seq int) string {
	return fmt.Sprintf("commit-l%d-%06d.log", laneID, seq)
}

func valueLogName(laneID, seq int) string {
	return fmt.Sprintf("value-l%d-%06d.log", laneID, seq)
}

func (l *lane) setVlogSeq(seq int) {
	l.vlogSeq = seq
	l.vlogSeqAtomic.Store(int32(seq))
}

func (l *lane) loadVlogSeqAtomic() int {
	return int(l.vlogSeqAtomic.Load())
}

func (l *lane) pinInFlightValueLogFileID(fileID uint32) {
	if l == nil || fileID == 0 || !page.IsValueLogFileID(fileID) {
		return
	}
	l.inFlightValueLogMu.Lock()
	if l.inFlightValueLogRefs == nil {
		l.inFlightValueLogRefs = make(map[uint32]int32, 2)
	}
	l.inFlightValueLogRefs[fileID]++
	l.inFlightValueLogMu.Unlock()
}

func (l *lane) unpinInFlightValueLogFileID(fileID uint32) {
	if l == nil || fileID == 0 {
		return
	}
	l.inFlightValueLogMu.Lock()
	if refs := l.inFlightValueLogRefs[fileID]; refs <= 1 {
		delete(l.inFlightValueLogRefs, fileID)
	} else {
		l.inFlightValueLogRefs[fileID] = refs - 1
	}
	l.inFlightValueLogMu.Unlock()
}

func (l *lane) collectInFlightValueLogFileIDs(dst *map[uint32]struct{}) {
	if l == nil || dst == nil {
		return
	}
	l.inFlightValueLogMu.Lock()
	if len(l.inFlightValueLogRefs) > 0 {
		if *dst == nil {
			*dst = make(map[uint32]struct{}, len(l.inFlightValueLogRefs))
		}
		for fileID, refs := range l.inFlightValueLogRefs {
			if refs > 0 {
				(*dst)[fileID] = struct{}{}
			}
		}
	}
	l.inFlightValueLogMu.Unlock()
}

type inFlightValueLogEntry struct {
	lane   *lane
	fileID uint32
}

// inFlightValueLogPin holds per-lane reference counts for value-log segment
// file IDs appended by an in-flight writer until those pointers are recorded
// in a mutable memtable shard (or unwound on error).
type inFlightValueLogPin struct {
	inline [2]inFlightValueLogEntry
	n      int
	extra  []inFlightValueLogEntry
}

func (p *inFlightValueLogPin) has(l *lane, fileID uint32) bool {
	for i := 0; i < p.n; i++ {
		if p.inline[i].lane == l && p.inline[i].fileID == fileID {
			return true
		}
	}
	for i := range p.extra {
		if p.extra[i].lane == l && p.extra[i].fileID == fileID {
			return true
		}
	}
	return false
}

func (p *inFlightValueLogPin) record(l *lane, fileID uint32) {
	entry := inFlightValueLogEntry{lane: l, fileID: fileID}
	if p.n < len(p.inline) {
		p.inline[p.n] = entry
		p.n++
		return
	}
	p.extra = append(p.extra, entry)
}

func (p *inFlightValueLogPin) pin(l *lane, fileID uint32) {
	if p == nil || l == nil || fileID == 0 || !page.IsValueLogFileID(fileID) {
		return
	}
	if p.has(l, fileID) {
		return
	}
	l.pinInFlightValueLogFileID(fileID)
	p.record(l, fileID)
}

func (p *inFlightValueLogPin) pinPtrs(l *lane, ptrs []page.ValuePtr) {
	if p == nil || l == nil || len(ptrs) == 0 {
		return
	}
	var lastID uint32
	for i := range ptrs {
		id := ptrs[i].FileID
		if id == 0 || id == lastID {
			continue
		}
		lastID = id
		p.pin(l, id)
	}
}

// adopt takes ownership of an in-flight refcount already incremented on l
// (e.g. inside flushVlogRequests before unlocking l.vlogMu).
func (p *inFlightValueLogPin) adopt(l *lane, fileID uint32) {
	if l == nil || fileID == 0 || !page.IsValueLogFileID(fileID) {
		return
	}
	if p == nil {
		l.unpinInFlightValueLogFileID(fileID)
		return
	}
	if p.has(l, fileID) {
		// Already pinned by this holder; drop the duplicate refcount.
		l.unpinInFlightValueLogFileID(fileID)
		return
	}
	p.record(l, fileID)
}

func (p *inFlightValueLogPin) mergeFrom(src *inFlightValueLogPin) {
	if src == nil {
		return
	}
	for i := 0; i < src.n; i++ {
		e := src.inline[i]
		p.adopt(e.lane, e.fileID)
		src.inline[i] = inFlightValueLogEntry{}
	}
	src.n = 0
	for i := range src.extra {
		e := src.extra[i]
		p.adopt(e.lane, e.fileID)
	}
	src.extra = src.extra[:0]
}

func (p *inFlightValueLogPin) Release() {
	if p == nil {
		return
	}
	for i := 0; i < p.n; i++ {
		e := p.inline[i]
		e.lane.unpinInFlightValueLogFileID(e.fileID)
		p.inline[i] = inFlightValueLogEntry{}
	}
	p.n = 0
	for i := range p.extra {
		e := p.extra[i]
		e.lane.unpinInFlightValueLogFileID(e.fileID)
		p.extra[i] = inFlightValueLogEntry{}
	}
	p.extra = p.extra[:0]
}
