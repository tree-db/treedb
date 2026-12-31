package commitlog

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/internal/crc"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/stableio"
)

const (
	fixedWALHeaderSize              = 4096
	fixedWALWitnessSize             = 96
	fixedWALAlignment               = 64
	fixedWALDefaultCapacity         = 4_199_424
	fixedWALDefaultPhysicalBudget   = 64 << 20
	fixedWALBulkStreamMinIncoming   = 32 << 10
	fixedWALBulkSteppingMinIncoming = 72 << 10
	fixedWALBulkSteppingFastMin     = 96 << 10
	fixedWALBulkSteppingMinFrames   = 8
	fixedWALReadBufferSize          = 64 << 10
	fixedWALPendingRetainMaxCap     = 16 << 20
	fixedWALExtentBufPoolMaxCap     = 16 << 20
	fixedWALExtentBufPoolMinSize    = 256 << 10
)

// Read-only zero block shared by writeInitializedFixedWAL to avoid allocating
// per segment initialization and reduce pwrite syscall count for multi-MiB reserves.
var fixedWALZeroBlock [1 << 20]byte

// fixedWALExtentToEndMagicCRCDiff is the constant GF(2) XOR delta between
// CRC32(header[:92]) (starting with fixedWALExtentMagic) and CRC32(footer[:92])
// (identical bytes [8:92], starting with fixedWALEndMagic). Because CRC32-IEEE
// is affine over GF(2), CRC32(footer[:92]) == CRC32(header[:92]) ^ diff for
// every canonical 96-byte fixed-WAL extent witness pair.
var fixedWALExtentToEndMagicCRCDiff uint32

func init() {
	var hdrZero, endZero [fixedWALWitnessSize - 4]byte
	copy(hdrZero[:8], fixedWALExtentMagic[:])
	copy(endZero[:8], fixedWALEndMagic[:])
	fixedWALExtentToEndMagicCRCDiff = crc.Checksum(hdrZero[:]) ^ crc.Checksum(endZero[:])
}

// fixedWALExtentCRCCombineMinLen is the minimum segment length (8-byte header +
// frame payload) at which combining the 8-byte header CRC with the already-
// computed frame CRC via nibble-table crc.Combine beats rehashing the entire
// slice with hardware CRC32.
const fixedWALExtentCRCCombineMinLen = 192

// crc32IEEECombine combines crc1 = CRC32_IEEE(a) and crc2 = CRC32_IEEE(b) where
// len(b) == len2, returning CRC32_IEEE(a || b).
func crc32IEEECombine(crc1, crc2 uint32, len2 int) uint32 {
	return crc.Combine(crc1, crc2, len2)
}

func (state *fixedWAL) extentWitnessHeaderCRC(header []byte) uint32 {
	if len(header) < 92 {
		return crc.Checksum(header)
	}
	if state == nil ||
		[8]byte(header[:8]) != fixedWALExtentMagic ||
		[16]byte(header[8:24]) != state.identity {
		return crc.Checksum(header[:92])
	}
	if !state.headerPrefixValid || state.headerPrefixIdentity != state.identity {
		var prefix [24]byte
		copy(prefix[:8], fixedWALExtentMagic[:])
		copy(prefix[8:24], state.identity[:])
		state.headerPrefixCRC = crc.Checksum(prefix[:])
		state.headerPrefixIdentity = state.identity
		state.headerPrefixValid = true
	}
	return crc.Update(state.headerPrefixCRC, header[24:92])
}

var fixedWALExtentBufBucketCaps = [...]int{
	256 << 10,
	512 << 10,
	1 << 20,
	2 << 20,
	4 << 20,
	8 << 20,
	fixedWALExtentBufPoolMaxCap,
}

type fixedWALExtentBufLease struct {
	buf []byte
}

var fixedWALExtentBufPools [len(fixedWALExtentBufBucketCaps)]sync.Pool

const (
	fixedWALExtentBufStrongMaxSlots = 4
	fixedWALExtentBufStrongMaxBytes = 24 << 20
)

var (
	fixedWALExtentBufStrongMu    sync.Mutex
	fixedWALExtentBufStrongSlots [fixedWALExtentBufStrongMaxSlots]*fixedWALExtentBufLease
	fixedWALExtentBufStrongCount int
	fixedWALExtentBufStrongBytes int
	fixedWALReadBufPool          sync.Pool
)

func acquireFixedWALReadBuf(r io.Reader) *bufio.Reader {
	if v := fixedWALReadBufPool.Get(); v != nil {
		if br, ok := v.(*bufio.Reader); ok && br != nil {
			br.Reset(r)
			return br
		}
	}
	return bufio.NewReaderSize(r, fixedWALReadBufferSize)
}

func releaseFixedWALReadBuf(br *bufio.Reader) {
	if br == nil {
		return
	}
	br.Reset(nil)
	fixedWALReadBufPool.Put(br)
}

func acquireFixedWALExtentBuf(size int) (*fixedWALExtentBufLease, []byte) {
	for i, capLimit := range fixedWALExtentBufBucketCaps {
		if size <= capLimit {
			// Check bounded strong slots first so GC does not evict hot 2-4 MiB
			// WAL extent/scan buffers mid-run. Accept exact or next-size bucket.
			maxAccept := capLimit
			if i+1 < len(fixedWALExtentBufBucketCaps) {
				maxAccept = fixedWALExtentBufBucketCaps[i+1]
			}
			fixedWALExtentBufStrongMu.Lock()
			best := -1
			for idx := fixedWALExtentBufStrongCount - 1; idx >= 0; idx-- {
				c := cap(fixedWALExtentBufStrongSlots[idx].buf)
				if c >= size && c <= maxAccept {
					if best < 0 || c < cap(fixedWALExtentBufStrongSlots[best].buf) {
						best = idx
						if c == capLimit {
							break
						}
					}
				}
			}
			if best >= 0 {
				lease := fixedWALExtentBufStrongSlots[best]
				last := fixedWALExtentBufStrongCount - 1
				fixedWALExtentBufStrongSlots[best] = fixedWALExtentBufStrongSlots[last]
				fixedWALExtentBufStrongSlots[last] = nil
				fixedWALExtentBufStrongCount = last
				fixedWALExtentBufStrongBytes -= cap(lease.buf)
				fixedWALExtentBufStrongMu.Unlock()
				return lease, lease.buf[:size]
			}
			fixedWALExtentBufStrongMu.Unlock()

			if v := fixedWALExtentBufPools[i].Get(); v != nil {
				if lease, ok := v.(*fixedWALExtentBufLease); ok && lease != nil && cap(lease.buf) >= size && cap(lease.buf) <= fixedWALExtentBufPoolMaxCap {
					return lease, lease.buf[:size]
				}
			}
			lease := &fixedWALExtentBufLease{buf: make([]byte, capLimit)}
			return lease, lease.buf[:size]
		}
	}
	return nil, make([]byte, size)
}

func releaseFixedWALExtentBuf(lease *fixedWALExtentBufLease) {
	if lease == nil || cap(lease.buf) > fixedWALExtentBufPoolMaxCap {
		return
	}
	c := cap(lease.buf)
	if c >= fixedWALExtentBufPoolMinSize {
		lease.buf = lease.buf[:0]
		fixedWALExtentBufStrongMu.Lock()
		if fixedWALExtentBufStrongCount < fixedWALExtentBufStrongMaxSlots && fixedWALExtentBufStrongBytes+c <= fixedWALExtentBufStrongMaxBytes {
			fixedWALExtentBufStrongSlots[fixedWALExtentBufStrongCount] = lease
			fixedWALExtentBufStrongCount++
			fixedWALExtentBufStrongBytes += c
			fixedWALExtentBufStrongMu.Unlock()
			return
		}
		fixedWALExtentBufStrongMu.Unlock()
	}
	for i := len(fixedWALExtentBufBucketCaps) - 1; i >= 0; i-- {
		if c >= fixedWALExtentBufBucketCaps[i] {
			lease.buf = lease.buf[:0]
			fixedWALExtentBufPools[i].Put(lease)
			return
		}
	}
}

func acquireFixedWALPendingBuf(size int) []byte {
	if size < fixedWALExtentBufPoolMinSize || size > fixedWALExtentBufPoolMaxCap {
		return nil
	}
	_, buf := acquireFixedWALExtentBuf(size)
	return buf
}

func releaseFixedWALPendingBuf(buf []byte) {
	if cap(buf) < fixedWALExtentBufPoolMinSize || cap(buf) > fixedWALExtentBufPoolMaxCap {
		return
	}
	releaseFixedWALExtentBuf(&fixedWALExtentBufLease{buf: buf[:0]})
}

func transferFixedWALPendingBuf(dst, src *fixedWAL) {
	if dst == nil || src == nil || len(src.pending) != 0 || cap(src.pending) <= cap(dst.pending) || cap(src.pending) > fixedWALPendingRetainMaxCap {
		return
	}
	dst.pending = src.pending[:0]
	src.pending = nil
}

// Initialization uses distinct operations so failure tests can inject an actual
// partial reserve write or full-sync failure without changing append I/O.
var fixedWALInitializeWrite = writeFixedAt
var fixedWALInitializeSync = stableio.SyncFile
var fixedWALPreallocate = preallocateFixedWAL
var fixedWALUnacceptedSync = stableio.SyncFile
var fixedWALRepairWrite = writeFixedAt
var fixedWALRepairSync = stableio.SyncFile
var fixedWALRepairOpen = rootpublication.OpenStableChildFile
var fixedWALProbePwritev2DSyncFn = probeFixedWALPwritev2DSync
var fixedWALPwritev2DSyncFn = pwritev2FixedAtPartsDSync

func writeFixedAtPartsDSync(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
	return fixedWALPwritev2DSyncFn(file, offset, header, frame, tail)
}

var fixedWALMagic = [8]byte{'T', 'D', 'B', 'W', 'A', 'L', 3, 0}
var fixedWALMagicV4 = [8]byte{'T', 'D', 'B', 'W', 'A', 'L', 4, 0}
var fixedWALExtentMagic = [8]byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0}
var fixedWALEndMagic = [8]byte{'T', 'D', 'B', 'E', 'N', 'D', 3, 0}
var fixedWALStoreIDMagic = [8]byte{'T', 'D', 'B', 'S', 'I', 'D', '1', 0}

const (
	fixedWALStoreIDMagicOffset = 48
	fixedWALStoreIDOffset      = 56
	fixedWALStoreIDCRCOffset   = 64
	fixedWALStoreIDEndOffset   = 68

	// fixedWALWitnessFlagsOffset is the first reserved byte (76) of the
	// 96-byte extent witness header/footer, covered by the witness CRC32 in
	// bytes [92:96]. A zero value denotes a legacy (pre-flag) witness.
	fixedWALWitnessFlagsOffset = 76
	// fixedWALWitnessFlagAllRelaxed records CRC-authenticated witness metadata
	// proving every frame written into this extent was CommandDurabilityRelaxed.
	fixedWALWitnessFlagAllRelaxed byte = 1 << 0
	// fixedWALWitnessFlagDurable records CRC-authenticated witness metadata
	// proving this extent was written with CommandDurabilityDurable.
	fixedWALWitnessFlagDurable byte = 1 << 1
)

func encodeFixedWALStoreIDHeader(header []byte, storeID uint64) {
	if storeID == 0 || len(header) < fixedWALStoreIDEndOffset {
		return
	}
	copy(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDOffset], fixedWALStoreIDMagic[:])
	binary.LittleEndian.PutUint64(header[fixedWALStoreIDOffset:fixedWALStoreIDCRCOffset], storeID)
	binary.LittleEndian.PutUint32(header[fixedWALStoreIDCRCOffset:fixedWALStoreIDEndOffset], crc.Checksum(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDCRCOffset]))
}

func decodeFixedWALStoreIDHeader(header []byte) (uint64, error) {
	if len(header) < fixedWALStoreIDEndOffset {
		return 0, ErrCorrupt
	}
	if allZeroBytes(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDEndOffset]) {
		return 0, nil
	}
	if !bytes.Equal(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDOffset], fixedWALStoreIDMagic[:]) {
		return 0, ErrCorrupt
	}
	storeID := binary.LittleEndian.Uint64(header[fixedWALStoreIDOffset:fixedWALStoreIDCRCOffset])
	if storeID == 0 {
		return 0, ErrCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(header[fixedWALStoreIDCRCOffset:fixedWALStoreIDEndOffset])
	if crc.Checksum(header[fixedWALStoreIDMagicOffset:fixedWALStoreIDCRCOffset]) != wantCRC {
		return 0, ErrCorrupt
	}
	return storeID, nil
}

func isFixedWALMagic(prefix []byte) bool {
	return len(prefix) >= 8 && (bytes.Equal(prefix[:8], fixedWALMagic[:]) || bytes.Equal(prefix[:8], fixedWALMagicV4[:]))
}

func isFixedWALV4Magic(prefix []byte) bool {
	return len(prefix) >= 8 && bytes.Equal(prefix[:8], fixedWALMagicV4[:])
}

func fillFixedWALIdentity(dst *[16]byte) error {
	for {
		if _, err := rand.Read(dst[:]); err != nil {
			return err
		}
		if !allZeroBytes(dst[:]) {
			return nil
		}
	}
}

type fixedWALExtent struct{ physical, logical, length, end int64 }
type fixedWALValidatedFrame struct {
	logicalStart int64
	logicalEnd   int64
	payloadLen   int64
	lsn          uint64
}
type fixedWAL struct {
	identity                    [16]byte
	headerPrefixIdentity        [16]byte
	headerPrefixCRC             uint32
	headerPrefixValid           bool
	storeID                     uint64
	capacity, physical, logical int64
	syncedPhysical              int64
	dsyncedPhysical             int64
	relaxedFrontier             int64
	v4                          bool
	dirtyRelaxedTail            bool
	tailZeroed                  bool
	mmapDirty                   bool
	mmap                        []byte
	pending                     []byte
	pendingLogical              int64
	pendingPhysical             int64
	pendingTrustedEnd           int
	pendingTrustedLastLSN       uint64
	maxIncoming                 int64
	lastLSN                     uint64
	reconstructedFooters        uint64
	incomplete                  map[int64]*CommandWALIncompleteFrame
	extents                     []fixedWALExtent          // Read/repair index populated by loadFixedWAL.
	validatedFrames             []fixedWALValidatedFrame  // Validated frame summaries populated by loadFixedWAL.
	extentsPoolPtr              *[]fixedWALExtent         // Optional pool handle recycled by Reader.Close.
	validatedFramesPoolPtr      *[]fixedWALValidatedFrame // Optional pool handle recycled by Reader.Close.
}

const fixedWALReaderSlicePoolMaxCap = 262144

type fixedWALMappedCandidate struct {
	pos           int64
	start         int64
	length        int64
	end           int64
	wantExtentCRC uint32
	wantFirst     uint64
	wantLast      uint64
}

type fixedWALMappedExtentResult struct {
	first          uint64
	last           uint64
	extentCRC      uint32
	hasSingle      bool
	footerMismatch bool
	singleFrame    fixedWALValidatedFrame
	extraFrames    []fixedWALValidatedFrame
	err            error
}

var (
	fixedWALExtentSlicePool             sync.Pool
	fixedWALValidatedFrameSlicePool     sync.Pool
	fixedWALMappedCandidateSlicePool    sync.Pool
	fixedWALMappedExtentResultSlicePool sync.Pool
)

func acquireFixedWALMappedCandidates(est int) ([]fixedWALMappedCandidate, *[]fixedWALMappedCandidate) {
	if est < 64 {
		est = 64
	}
	if est <= fixedWALReaderSlicePoolMaxCap {
		if v := fixedWALMappedCandidateSlicePool.Get(); v != nil {
			if p, ok := v.(*[]fixedWALMappedCandidate); ok && p != nil {
				s := *p
				if cap(s) < est {
					s = make([]fixedWALMappedCandidate, 0, est)
				}
				return s[:0], p
			}
		}
		s := make([]fixedWALMappedCandidate, 0, est)
		return s, &s
	}
	return make([]fixedWALMappedCandidate, 0, est), nil
}

func releaseFixedWALMappedCandidates(s []fixedWALMappedCandidate, p *[]fixedWALMappedCandidate) {
	if p != nil && cap(s) <= fixedWALReaderSlicePoolMaxCap {
		*p = s[:0]
		fixedWALMappedCandidateSlicePool.Put(p)
	}
}

func acquireFixedWALMappedResults(n int) ([]fixedWALMappedExtentResult, *[]fixedWALMappedExtentResult) {
	if n <= fixedWALReaderSlicePoolMaxCap {
		if v := fixedWALMappedExtentResultSlicePool.Get(); v != nil {
			if p, ok := v.(*[]fixedWALMappedExtentResult); ok && p != nil {
				s := *p
				if cap(s) < n {
					s = make([]fixedWALMappedExtentResult, n)
				} else {
					s = s[:n]
				}
				return s, p
			}
		}
		s := make([]fixedWALMappedExtentResult, n)
		return s, &s
	}
	return make([]fixedWALMappedExtentResult, n), nil
}

func releaseFixedWALMappedResults(s []fixedWALMappedExtentResult, p *[]fixedWALMappedExtentResult) {
	if p != nil && cap(s) <= fixedWALReaderSlicePoolMaxCap {
		clear(s)
		*p = s[:0]
		fixedWALMappedExtentResultSlicePool.Put(p)
	}
}

func (state *fixedWAL) acquireReaderSlices(est int) {
	if state == nil || state.extentsPoolPtr != nil || state.validatedFramesPoolPtr != nil {
		return
	}
	if est < 64 {
		est = 64
	}
	if est <= fixedWALReaderSlicePoolMaxCap {
		if v := fixedWALExtentSlicePool.Get(); v != nil {
			if p, ok := v.(*[]fixedWALExtent); ok && p != nil {
				s := *p
				if cap(s) < est {
					s = make([]fixedWALExtent, 0, est)
				}
				state.extentsPoolPtr = p
				state.extents = s[:0]
			}
		}
		if state.extentsPoolPtr == nil {
			s := make([]fixedWALExtent, 0, est)
			p := &s
			state.extentsPoolPtr = p
			state.extents = s
		}
		if v := fixedWALValidatedFrameSlicePool.Get(); v != nil {
			if p, ok := v.(*[]fixedWALValidatedFrame); ok && p != nil {
				s := *p
				if cap(s) < est {
					s = make([]fixedWALValidatedFrame, 0, est)
				}
				state.validatedFramesPoolPtr = p
				state.validatedFrames = s[:0]
			}
		}
		if state.validatedFramesPoolPtr == nil {
			s := make([]fixedWALValidatedFrame, 0, est)
			p := &s
			state.validatedFramesPoolPtr = p
			state.validatedFrames = s
		}
		return
	}
	state.extents = make([]fixedWALExtent, 0, est)
	state.validatedFrames = make([]fixedWALValidatedFrame, 0, est)
}

func (state *fixedWAL) releaseReaderSlices() {
	if state == nil {
		return
	}
	if p := state.extentsPoolPtr; p != nil {
		if cap(state.extents) <= fixedWALReaderSlicePoolMaxCap {
			*p = state.extents[:0]
			fixedWALExtentSlicePool.Put(p)
		}
		state.extentsPoolPtr = nil
	}
	if p := state.validatedFramesPoolPtr; p != nil {
		if cap(state.validatedFrames) <= fixedWALReaderSlicePoolMaxCap {
			*p = state.validatedFrames[:0]
			fixedWALValidatedFrameSlicePool.Put(p)
		}
		state.validatedFramesPoolPtr = nil
	}
	state.extents = nil
	state.validatedFrames = nil
}

func (state *fixedWAL) adoptPrefaultedMmap(ahead *fixedWALAheadReserve) {
	if state == nil || state.mmap != nil || ahead == nil || ahead.state != state {
		return
	}
	mapped := ahead.takePrefaultedMmap()
	if int64(len(mapped)) >= state.capacity {
		state.mmap = mapped
	} else if len(mapped) > 0 {
		unmapFixedWAL(mapped)
	}
}

func (state *fixedWAL) tryMapWritable(file *os.File) {
	if state == nil || state.mmap != nil || file == nil || state.capacity <= 0 {
		return
	}
	if mapped, err := mapFixedWALWritable(file, state.capacity); err == nil && len(mapped) >= int(state.capacity) {
		state.mmap = mapped
	}
}

func (state *fixedWAL) closeMmap() {
	if state == nil || len(state.mmap) == 0 {
		return
	}
	unmapFixedWAL(state.mmap)
	state.mmap = nil
	state.mmapDirty = false
}

func (state *fixedWAL) syncMappedIfDirty() error {
	if state == nil || !state.mmapDirty || len(state.mmap) == 0 {
		return nil
	}
	if err := fixedWALMsyncFn(state.mmap, state.physical); err != nil {
		return err
	}
	state.mmapDirty = false
	return nil
}

func (state *fixedWAL) detachMmapForAsyncSync() (mapped []byte, end int64) {
	if state == nil || len(state.mmap) == 0 {
		return nil, 0
	}
	mapped, end = state.mmap, state.physical
	state.mmap = nil
	state.mmapDirty = false
	return mapped, end
}

// fixedWALMsyncFn defaults to msyncFixedWAL and can be overridden in tests.
var fixedWALMsyncFn = msyncFixedWAL

// clearDirtyRelaxedTail zeroes an interrupted unacknowledged relaxed tail in
// [state.physical : state.capacity] in two synced phases so the witness range
// at state.physical stays non-zero until every byte beyond it is durably zero.
// Even if interrupted mid-write, reopen continues to classify the tail as a
// dirty relaxed tail rather than "occupied bytes after gap".
func (state *fixedWAL) clearDirtyRelaxedTail(file *os.File) error {
	if state == nil || !state.dirtyRelaxedTail || file == nil {
		return nil
	}
	if state.v4 {
		witnessLen := min(int64(fixedWALWitnessSize), state.capacity-state.physical)
		if witnessLen > 0 {
			if err := writeFixedAt(file, fixedWALZeroBlock[:witnessLen], state.physical); err != nil {
				return err
			}
			if err := syncWALData(file); err != nil {
				return err
			}
		}
		state.dirtyRelaxedTail = false
		return nil
	}
	tailStart := min(state.physical+fixedWALWitnessSize, state.capacity)
	for off := tailStart; off < state.capacity; {
		size := min(int64(len(fixedWALZeroBlock)), state.capacity-off)
		if err := writeFixedAt(file, fixedWALZeroBlock[:size], off); err != nil {
			return err
		}
		off += size
	}
	if tailStart < state.capacity {
		if err := syncWALData(file); err != nil {
			return err
		}
	}
	witnessLen := tailStart - state.physical
	if witnessLen > 0 {
		if err := writeFixedAt(file, fixedWALZeroBlock[:witnessLen], state.physical); err != nil {
			return err
		}
		if err := syncWALData(file); err != nil {
			return err
		}
	}
	state.dirtyRelaxedTail = false
	state.tailZeroed = true
	return nil
}

func isRelaxedFixedWALFrame(frame []byte) bool {
	// A V2 frame is [8-byte segmentHeader][56-byte V2 header ...], where
	// bytes [4:6] of the V2 header are Version and [54:56] are DurabilityClass.
	if len(frame) < segmentHeaderSize+56 {
		return false
	}
	hdr := frame[segmentHeaderSize:]
	return binary.LittleEndian.Uint16(hdr[4:6]) == CommandFrameVersionV2 &&
		CommandDurabilityClass(binary.LittleEndian.Uint16(hdr[54:56])) == CommandDurabilityRelaxed
}

func fixedWALExtentWitnessFlags(frame []byte) byte {
	if len(frame) < segmentHeaderSize+56 {
		return 0
	}
	hdr := frame[segmentHeaderSize:]
	if binary.LittleEndian.Uint16(hdr[4:6]) != CommandFrameVersionV2 {
		return 0
	}
	switch CommandDurabilityClass(binary.LittleEndian.Uint16(hdr[54:56])) {
	case CommandDurabilityRelaxed:
		return fixedWALWitnessFlagAllRelaxed
	case CommandDurabilityDurable:
		return fixedWALWitnessFlagDurable
	default:
		return 0
	}
}

func fixedWALAlign(n int64) int64 { return (n + fixedWALAlignment - 1) &^ (fixedWALAlignment - 1) }

// FixedWALCreationSupported reports whether atomic retained-parent publication
// and namespace persistence are supported. Other platforms retain the original
// stream WAL and full-file sync; existing fixed containers remain readable.
func FixedWALCreationSupported() bool { return fixedWALCreationSupported }

// fixedWALCapacity validates an exact physical byte budget, independently of
// the journal's logical rotation target. Published files are never resized.
func fixedWALCapacity(capacity int64) (int64, error) {
	if capacity < fixedWALHeaderSize+2*fixedWALWitnessSize+fixedWALAlignment || capacity > int64(1<<63-1)-(fixedWALAlignment-1) {
		return 0, ErrRecordTooLarge
	}
	return fixedWALAlign(capacity), nil
}

func fixedWALPhysicalBudget(target int64) (int64, error) {
	if target <= 0 {
		return fixedWALDefaultPhysicalBudget, nil
	}
	const overhead = fixedWALHeaderSize + 2*fixedWALWitnessSize + (fixedWALAlignment - 1)
	if target > int64(1<<63-1)-overhead-(fixedWALAlignment-1) {
		return 0, ErrRecordTooLarge
	}
	return fixedWALAlign(target + overhead), nil
}

// fixedWALExtentEnd is the actual existing on-disk extent geometry. Capacity
// adds its final alignment, without changing a witness offset or format byte.
func fixedWALExtentEnd(start, frameBytes int64) (int64, error) {
	const overhead = 2*fixedWALWitnessSize + (fixedWALAlignment - 1)
	if start < fixedWALHeaderSize || frameBytes < 0 || start > int64(1<<63-1)-overhead || frameBytes > int64(1<<63-1)-overhead-start {
		return 0, ErrRecordTooLarge
	}
	return fixedWALAlign(start+fixedWALWitnessSize+frameBytes) + fixedWALWitnessSize, nil
}

func fixedWALFrameCapacity(frameBytes int64) (int64, error) {
	end, err := fixedWALExtentEnd(fixedWALHeaderSize, frameBytes)
	if err != nil || end > int64(1<<63-1)-(fixedWALAlignment-1) {
		return 0, ErrRecordTooLarge
	}
	return fixedWALAlign(end), nil
}

type fixedWALRotationReason uint8

const (
	fixedWALForcedRotation fixedWALRotationReason = iota
	fixedWALLogicalRotation
	fixedWALPressureRotation
)

type fixedWALSizePlan struct {
	capacity, incoming int64
	bulkStream         bool
}

// fixedWALBulkStreamSuccessor reports whether a production command-WAL
// rotation should switch to an append-only stream segment instead of
// zero-filling a multi-MiB fixed container.
//
// Durable writes (relaxed == false) stay on pre-initialized fixed containers
// (grown asynchronously via fixed_wal_ahead) so every group-commit fdatasync
// remains data-only without ext4 i_size/jbd2 metadata journal commits or
// cross-subsystem metadata contention. Relaxed bulk workloads (relaxed == true
// and large frames >= fixedWALBulkStreamMinIncoming), which write large
// uncompressed WAL volume without per-batch fdatasync, switch to append-only
// stream segments on pressure/logical rotation to eliminate multi-MiB
// zero-fill write amplification. Forced/checkpoint rotations (and logical
// rotations for small frames) return to a fresh 4 MiB fixed container.
func fixedWALBulkStreamSuccessor(current *fixedWAL, reason fixedWALRotationReason, incoming int64, relaxed bool) bool {
	if reason == fixedWALForcedRotation {
		return false
	}
	effectiveIncoming := incoming
	if current != nil && current.maxIncoming > effectiveIncoming {
		effectiveIncoming = current.maxIncoming
	}
	if !relaxed {
		if required, err := fixedWALFrameCapacity(effectiveIncoming); err == nil && required <= fixedWALDefaultPhysicalBudget {
			return false
		}
	}
	return effectiveIncoming >= fixedWALBulkStreamMinIncoming
}

// The plan lives only during existing exclusive writer ownership. It is a
// physical reserve decision, never a logical frontier or durability receipt.
func (w *Writer) fixedSuccessorSizePlan() (fixedWALSizePlan, error) {
	if w.productionMediumPolicy && !w.preferExt4Stream && fixedWALBulkStreamSuccessor(w.fixed, w.fixedRotationReason, w.fixedIncomingBytes, w.fixedRelaxedRotation) {
		return fixedWALSizePlan{incoming: w.fixedIncomingBytes, bulkStream: true}, nil
	}
	return fixedSuccessorSizePlanWithMode(w.fixed, w.fixedBudget, w.fixedRotationReason, w.fixedIncomingBytes, w.fixedRelaxedRotation)
}

// Immutable inputs also let a journal prepare a predicted pressure reserve
// without exposing the live Writer to its worker.
func fixedSuccessorSizePlan(current *fixedWAL, budget int64, reason fixedWALRotationReason, incoming int64) (fixedWALSizePlan, error) {
	return fixedSuccessorSizePlanWithMode(current, budget, reason, incoming, false)
}

func fixedSuccessorSizePlanWithMode(current *fixedWAL, budget int64, reason fixedWALRotationReason, incoming int64, relaxed bool) (fixedWALSizePlan, error) {
	plan := fixedWALSizePlan{incoming: incoming}
	if budget <= 0 {
		return plan, nil
	}
	// Keep normal successors within the existing ahead-reserve limit.
	// The exact incoming frame can still require a larger private file.
	budget = min(budget, fixedWALDefaultPhysicalBudget)
	base := min(int64(fixedWALDefaultCapacity), budget)
	normal := base
	if reason != fixedWALForcedRotation && current != nil {
		previous := min(current.capacity, budget)
		normal = max(base, previous)
		if reason == fixedWALPressureRotation {
			// Cap before addition: an oversized atomic frame grants no growth beyond B.
			normal = budget
			if previous < budget-previous {
				normal = previous + previous
			}
			// On relaxed point-write bursts starting from the initial 4 MiB
			// container, skip 8 MiB straight to 16 MiB (4 -> 16 -> 32 -> 64 MiB)
			// to eliminate an extra zero-fill + fsync + rotation barrier.
			if relaxed && current.capacity <= base && normal < budget {
				if normal >= budget-normal {
					normal = budget
				} else {
					normal += normal
				}
			}
		}
	}
	if reason == fixedWALPressureRotation && current != nil {
		effectiveIncoming := max(plan.incoming, current.maxIncoming)
		if effectiveIncoming >= fixedWALBulkSteppingMinIncoming {
			bulkRequired, err := fixedWALFrameCapacity(effectiveIncoming)
			if err != nil {
				return fixedWALSizePlan{}, err
			}
			// Compressed bulk frames (>=72 KiB, e.g. 80-650 KiB v4/v6 batches) and
			// multi-MiB frames quickly churn through small containers, adding
			// extra zero-fill + fsync + directory sync barriers that contend
			// with concurrent group-commit fdatasync.
			// - For >=72 KiB frames on the initial 4 MiB container, skip 8 MiB
			//   straight to 16 MiB (4 -> 16 -> 32 -> 64 MiB).
			// - For >=96 KiB frames (including compressed v7 BSON-columnar
			//   MinLZ bulk frames), step directly to the normal physical budget
			//   (4 -> 64 MiB) so bulk durable workloads avoid paying an extra
			//   intermediate 16 MiB zero-fill + fsync + rotation barrier, while
			//   still matching ahead-reserve and synchronous rotation plans when
			//   tiny barrier frames interleave with bulk frames.
			// - For multi-MiB frames, continue doubling until the successor
			//   holds at least 8 frames or reaches the normal budget cap.
			if effectiveIncoming >= fixedWALBulkSteppingFastMin {
				normal = budget
			} else if !relaxed && normal < budget && current.capacity <= base {
				if normal >= budget-normal {
					normal = budget
				} else {
					normal += normal
				}
			}
			for normal < budget && normal/bulkRequired < fixedWALBulkSteppingMinFrames {
				if normal >= budget-normal {
					normal = budget
					break
				}
				normal += normal
			}
		}
	}
	if plan.incoming > 0 {
		required, err := fixedWALFrameCapacity(plan.incoming)
		if err != nil {
			return fixedWALSizePlan{}, err
		}
		normal = max(normal, required)
	}
	capacity, err := fixedWALCapacity(normal)
	if err != nil {
		return fixedWALSizePlan{}, err
	}
	plan.capacity = capacity
	return plan, nil
}

// initializeFixedWAL publishes a fully initialized private file over an unused
// empty segment. A crash before publication leaves the canonical empty stream;
// a crash after it leaves a complete fixed container. Neither path needs a
// corruption exception in loadFixedWAL. Published containers are never resized.
// The replacement handle must reach every later resource/namespace token.
func initializeFixedWAL(file **os.File, capacity int64, parent *os.File) (*fixedWAL, error) {
	return initializeFixedWALWithParentSyncAndStoreID(file, capacity, parent, true, 0)
}

func initializeFixedWALWithStoreID(file **os.File, capacity int64, parent *os.File, storeID uint64) (*fixedWAL, error) {
	return initializeFixedWALWithParentSyncAndStoreID(file, capacity, parent, true, storeID)
}

func initializeFixedWALWithParentSync(file **os.File, capacity int64, parent *os.File, syncParent bool) (*fixedWAL, error) {
	return initializeFixedWALWithParentSyncAndStoreID(file, capacity, parent, syncParent, 0)
}

func initializeFixedWALWithParentSyncAndStoreID(file **os.File, capacity int64, parent *os.File, syncParent bool, storeID uint64) (*fixedWAL, error) {
	return initializeFixedWALWithParentSyncStoreIDAndMode(file, capacity, parent, syncParent, storeID, false)
}

func initializeFixedWALWithParentSyncStoreIDAndMode(file **os.File, capacity int64, parent *os.File, syncParent bool, storeID uint64, relaxed bool) (*fixedWAL, error) {
	if !FixedWALCreationSupported() {
		return nil, rootpublication.ErrNamespacePersistenceUnsupported
	}
	if _, err := fixedWALCapacity(capacity); err != nil {
		return nil, err
	}
	previous := *file
	info, err := previous.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != 0 {
		oldState, _, loadErr := loadFixedWAL(previous)
		if loadErr != nil {
			return nil, loadErr
		}
		if oldState == nil || oldState.logical != 0 {
			return nil, fmt.Errorf("commitlog: fixed WAL publication requires an unused empty segment")
		}
	}
	if parent == nil {
		parent, err = rootpublication.OpenStableParent(filepath.Dir(previous.Name()))
		if err != nil {
			return nil, err
		}
		defer parent.Close()
		syncParent = true
	}
	name := filepath.Base(previous.Name())
	if err = rootpublication.ValidateStableChildLink(parent, previous, name); err != nil {
		return nil, err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	privateName := fmt.Sprintf(".wal-initialize-%x", nonce)
	if !durabilitycut.Enabled() {
		recycledFile, recycledCap, adopted, adoptErr := adoptRecycledFixedWAL(parent, capacity, privateName)
		if adoptErr != nil {
			return nil, adoptErr
		}
		if adopted {
			defer func() {
				_ = recycledFile.Close()
				removePrivateFixedWAL(parent, privateName)
			}()
			state, err := writeRecycledFixedWALCancelableWithStoreID(recycledFile, recycledCap, storeID, nil)
			if err != nil {
				return nil, err
			}
			return publishFixedWALReplacementWithParentSync(file, parent, recycledFile, privateName, state, syncParent)
		}
	}
	private, err := rootpublication.OpenStableChildFile(parent, privateName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = private.Close()
		// Interrupted private names are ignored by segment discovery. Removal
		// is only hygiene and never an accepted-frame durability obligation.
		removePrivateFixedWAL(parent, privateName)
	}()
	if err = durabilitycut.EmitStableNamespace(durabilitycut.NamespaceCreate, durabilitycut.ResourceCommandWAL, parent.Name(), "", private.Name(), parent, private, "", privateName); err != nil {
		return nil, err
	}
	var state *fixedWAL
	if relaxed {
		state, err = writeFallocatedFixedWALCancelableWithStoreID(private, capacity, storeID, nil)
	} else {
		state, err = writeInitializedFixedWALCancelableWithStoreID(private, capacity, storeID, nil)
	}
	if err != nil {
		return nil, err
	}
	return publishFixedWALReplacementWithParentSync(file, parent, private, privateName, state, syncParent)
}

// publishFixedWALReplacement is shared by synchronous initialization and the
// journal's ahead reserve. Only the append owner calls it; private is already
// fully initialized and must not be written again.
func publishFixedWALReplacement(file **os.File, parent, private *os.File, privateName string, state *fixedWAL) (*fixedWAL, error) {
	return publishFixedWALReplacementWithParentSync(file, parent, private, privateName, state, true)
}

func publishFixedWALReplacementWithParentSync(file **os.File, parent, private *os.File, privateName string, state *fixedWAL, syncParent bool) (*fixedWAL, error) {
	previous := *file
	name := filepath.Base(previous.Name())
	if err := rootpublication.ValidateStableChildLink(parent, private, privateName); err != nil {
		return nil, err
	}
	initializedInfo, err := private.Stat()
	if err != nil {
		return nil, err
	}
	if !initializedInfo.Mode().IsRegular() || initializedInfo.Size() != state.capacity {
		return nil, fmt.Errorf("%w: initialized fixed WAL reserve changed shape", rootpublication.ErrResourceConflict)
	}
	if err = rootpublication.ValidateStableChildLink(parent, previous, name); err != nil {
		return nil, err
	}
	// Retain custody of the old empty handle until the replacement is open.
	// A failed reopen must not leave the caller holding a closed descriptor.
	publishErr := publishInitializedFixedWALWithSync(parent, privateName, name, syncParent)
	replacement, openErr := rootpublication.OpenStableChildFile(parent, name, os.O_RDWR, 0)
	if openErr != nil {
		return nil, errors.Join(publishErr, openErr)
	}
	*file = replacement // Also retain custody after a failed namespace sync.
	closeErr := previous.Close()
	if publishErr != nil || closeErr != nil {
		return nil, errors.Join(publishErr, closeErr)
	}
	replacementInfo, err := replacement.Stat()
	if err != nil {
		return nil, err
	}
	if !os.SameFile(initializedInfo, replacementInfo) {
		return nil, fmt.Errorf("%w: fixed WAL publication changed initialized identity", rootpublication.ErrResourceConflict)
	}
	return state, nil
}

var errFixedWALAheadCancelled = errors.New("commitlog: fixed WAL ahead reserve cancelled")

// writeInitializedFixedWAL writes only an unpublished private file. Every
// reserved byte reaches stable storage before the canonical name can see it.
func writeInitializedFixedWAL(file *os.File, capacity int64) (*fixedWAL, error) {
	return writeInitializedFixedWALCancelableWithStoreID(file, capacity, 0, nil)
}

func writeInitializedFixedWALCancelable(file *os.File, capacity int64, cancelled func() bool) (*fixedWAL, error) {
	return writeInitializedFixedWALCancelableWithStoreID(file, capacity, 0, cancelled)
}

func writeInitializedFixedWALCancelableWithStoreID(file *os.File, capacity int64, storeID uint64, cancelled func() bool) (*fixedWAL, error) {
	// Validate before creating buffers or writing the unpublished file.
	capacity, err := fixedWALCapacity(capacity)
	if err != nil {
		return nil, err
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	state := &fixedWAL{storeID: storeID, capacity: capacity, physical: fixedWALHeaderSize}
	if err := fillFixedWALIdentity(&state.identity); err != nil {
		return nil, err
	}
	header := make([]byte, fixedWALHeaderSize)
	copy(header, fixedWALMagic[:])
	copy(header[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(header[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(header[32:36], crc.Checksum(header[:32]))
	encodeFixedWALStoreIDHeader(header, storeID)
	if err := fixedWALInitializeWrite(file, header, 0); err != nil {
		return nil, err
	}
	const writebackHintChunk = 4 << 20
	hintWriteback := !durabilitycut.Enabled() && capacity >= writebackHintChunk
	var hintedEnd int64
	for off := int64(len(header)); off < capacity; {
		if cancelled != nil && cancelled() {
			return nil, errFixedWALAheadCancelled
		}
		n := min(int64(len(fixedWALZeroBlock)), capacity-off)
		if err := fixedWALInitializeWrite(file, fixedWALZeroBlock[:n], off); err != nil {
			return nil, err
		}
		off += n
		if hintWriteback && off-hintedEnd >= writebackHintChunk {
			hintFixedWALWriteback(file, hintedEnd, off-hintedEnd)
			hintedEnd = off
		}
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	if hintWriteback && hintedEnd < capacity {
		hintFixedWALWriteback(file, hintedEnd, capacity-hintedEnd)
	}
	root := filepath.Dir(file.Name())
	if err := durabilitycut.EmitStablePath(durabilitycut.BeforeDependencyFileSync, durabilitycut.ResourceCommandWAL, root, file.Name(), file); err != nil {
		return nil, err
	}
	if err := fixedWALInitializeSync(file); err != nil {
		return nil, err
	}
	if err := durabilitycut.EmitStablePath(durabilitycut.AfterDependencyFileSync, durabilitycut.ResourceCommandWAL, root, file.Name(), file); err != nil {
		return nil, err
	}
	state.tailZeroed = true
	state.syncedPhysical = fixedWALHeaderSize
	return state, nil
}

// writeFallocatedFixedWALCancelableWithStoreID initializes a fresh private
// fixed-WAL container for relaxed-durability workloads using fallocate(0) +
// an identity-fenced TDBWAL4 4 KiB header and 4 KiB zero stop-witness (8 KiB
// total) followed by a full SyncFile. Physical disk blocks are reserved before
// mmap so MAP_SHARED writes never SIGBUS on ENOSPC, and TDBWAL4 fencing matches
// recycled fixed-WAL recovery invariants without multi-MiB zero-fill stalls.
// When fallocate is unsupported or durabilitycut is active, it falls back to
// writeInitializedFixedWALCancelableWithStoreID.
func writeFallocatedFixedWALCancelableWithStoreID(file *os.File, capacity int64, storeID uint64, cancelled func() bool) (*fixedWAL, error) {
	capacity, err := fixedWALCapacity(capacity)
	if err != nil {
		return nil, err
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	if durabilitycut.Enabled() {
		return writeInitializedFixedWALCancelableWithStoreID(file, capacity, storeID, cancelled)
	}
	supported, preErr := fixedWALPreallocate(file, capacity)
	if preErr != nil {
		return nil, preErr
	}
	if !supported {
		return writeInitializedFixedWALCancelableWithStoreID(file, capacity, storeID, cancelled)
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	state := &fixedWAL{storeID: storeID, capacity: capacity, physical: fixedWALHeaderSize, v4: true, tailZeroed: true}
	if err := fillFixedWALIdentity(&state.identity); err != nil {
		return nil, err
	}
	var buf [2 * fixedWALHeaderSize]byte
	copy(buf[:8], fixedWALMagicV4[:])
	copy(buf[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(buf[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(buf[32:36], crc.Checksum(buf[:32]))
	encodeFixedWALStoreIDHeader(buf[:fixedWALHeaderSize], storeID)
	writeLen := min(int64(len(buf)), capacity)
	if err := fixedWALInitializeWrite(file, buf[:writeLen], 0); err != nil {
		return nil, err
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	if err := fixedWALInitializeSync(file); err != nil {
		return nil, err
	}
	state.syncedPhysical = fixedWALHeaderSize
	return state, nil
}

// writeRecycledFixedWAL re-initializes an already-allocated recycled fixed-WAL
// file as an identity-fenced TDBWAL4 container by overwriting only the 4 KiB
// header (with a fresh 128-bit cryptographic identity) and a 4 KiB zero
// stop-witness at offset 4096 (8 KiB total), followed by a single data-only
// fdatasync.
func writeRecycledFixedWAL(file *os.File, capacity int64) (*fixedWAL, error) {
	return writeRecycledFixedWALCancelableWithStoreID(file, capacity, 0, nil)
}

func writeRecycledFixedWALCancelable(file *os.File, capacity int64, cancelled func() bool) (*fixedWAL, error) {
	return writeRecycledFixedWALCancelableWithStoreID(file, capacity, 0, cancelled)
}

func writeRecycledFixedWALCancelableWithStoreID(file *os.File, capacity int64, storeID uint64, cancelled func() bool) (*fixedWAL, error) {
	capacity, err := fixedWALCapacity(capacity)
	if err != nil {
		return nil, err
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	state := &fixedWAL{storeID: storeID, capacity: capacity, physical: fixedWALHeaderSize, v4: true, tailZeroed: false}
	if err := fillFixedWALIdentity(&state.identity); err != nil {
		return nil, err
	}
	var buf [2 * fixedWALHeaderSize]byte
	copy(buf[:8], fixedWALMagicV4[:])
	copy(buf[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(buf[24:32], uint64(capacity))
	binary.LittleEndian.PutUint32(buf[32:36], crc.Checksum(buf[:32]))
	encodeFixedWALStoreIDHeader(buf[:fixedWALHeaderSize], storeID)
	writeLen := min(int64(len(buf)), capacity)
	if err := fixedWALInitializeWrite(file, buf[:writeLen], 0); err != nil {
		return nil, err
	}
	if cancelled != nil && cancelled() {
		return nil, errFixedWALAheadCancelled
	}
	if err := syncWALData(file); err != nil {
		return nil, err
	}
	state.syncedPhysical = fixedWALHeaderSize
	return state, nil
}
func writeFixedAt(file io.WriterAt, p []byte, offset int64) error {
	for len(p) > 0 {
		n, err := file.WriteAt(p, offset)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
		offset += int64(n)
	}
	return nil
}

// readFixedWALFull preserves the exact-read error identity of file.ReadAt.
func readFixedWALFull(input io.Reader, p []byte) (int, error) {
	n, err := io.ReadFull(input, p)
	if err == io.ErrUnexpectedEOF {
		// The former exact ReadAt calls reported EOF even after a partial read.
		err = io.EOF
	}
	return n, err
}

// HasFixedWALMagic only classifies the leading bytes of an open file.
// Callers must still validate the complete container before trusting its data.
func HasFixedWALMagic(file *os.File) (bool, error) {
	var prefix [8]byte
	n, err := file.ReadAt(prefix[:], 0)
	if err != nil && err != io.EOF {
		return false, err
	}
	return n == len(prefix) && (prefix == fixedWALMagic || prefix == fixedWALMagicV4), nil
}

// FixedWALLeadingSummary summarizes the valid extents (and any positively
// identified torn V2 extent) of a fixed-WAL container whose full loadFixedWAL
// validation failed. Recovery uses this to prevent relaxed covered-tail
// handling from silently dropping a mixed durable+relaxed fixed WAL or an
// inconclusively damaged fixed WAL whose durability class cannot be proved.
type FixedWALLeadingSummary struct {
	IsFixed            bool
	HasNonRelaxedFrame bool
	Inconclusive       bool
	MaxValidLSN        uint64
}

// InspectFixedWALLeadingFrames inspects path without requiring the full fixed
// container to be intact. For non-fixed stream files it returns IsFixed=false.
// For fixed-WAL containers it validates the 4096-byte header and scans all
// witness-bounded extents up to min(capacity, fileSize) with bounded per-frame
// scratch space (capped at normalizeMaxSegmentSize(maxFrameBytes)), reporting:
//   - HasNonRelaxedFrame: any intact frame or positively identified torn/truncated
//     V2 extent header has DurabilityClass != CommandDurabilityRelaxed.
//   - Inconclusive: header, witness metadata, surviving post-gap witnesses,
//     witness/payload/footer disagreements, or a damaged extent without
//     CRC-authenticated witness evidence (fixedWALWitnessFlagAllRelaxed)
//     prevented proving that the container holds only relaxed frames.
//   - MaxValidLSN: highest validated LSN observed across all reachable extents
//     (including CRC-verified witness bounds and intact extents after damage).
func InspectFixedWALLeadingFrames(path string, maxFrameBytes int64) (FixedWALLeadingSummary, error) {
	file, err := os.Open(path)
	if err != nil {
		return FixedWALLeadingSummary{}, err
	}
	defer file.Close()
	fixed, err := HasFixedWALMagic(file)
	if err != nil || !fixed {
		return FixedWALLeadingSummary{}, err
	}
	summary := FixedWALLeadingSummary{IsFixed: true}
	info, err := file.Stat()
	if err != nil {
		return summary, err
	}
	if info.Size() < fixedWALHeaderSize {
		summary.Inconclusive = true
		return summary, nil
	}
	var header [fixedWALHeaderSize]byte
	if _, err = file.ReadAt(header[:], 0); err != nil {
		return summary, err
	}
	isV4 := isFixedWALV4Magic(header[:])
	capacity := int64(binary.LittleEndian.Uint64(header[24:32]))
	relaxedFrontier := int64(binary.LittleEndian.Uint64(header[fixedWALRelaxedFrontierOffset : fixedWALRelaxedFrontierOffset+8]))
	if _, storeIDErr := decodeFixedWALStoreIDHeader(header[:]); storeIDErr != nil {
		summary.Inconclusive = true
		return summary, nil
	}
	if capacity < fixedWALHeaderSize ||
		crc.Checksum(header[:32]) != binary.LittleEndian.Uint32(header[32:36]) ||
		!allZeroBytes(header[36:fixedWALRelaxedFrontierOffset]) ||
		!allZeroBytes(header[fixedWALStoreIDEndOffset:]) {
		summary.Inconclusive = true
		return summary, nil
	}
	if isV4 && allZeroBytes(header[8:24]) {
		summary.Inconclusive = true
		return summary, nil
	}
	if relaxedFrontier != 0 && (relaxedFrontier < fixedWALHeaderSize || relaxedFrontier > capacity || relaxedFrontier%32 != 0) {
		summary.Inconclusive = true
		return summary, nil
	}
	var identity [16]byte
	copy(identity[:], header[8:24])
	limit := min(capacity, info.Size())
	frameCap := normalizeMaxSegmentSize(maxFrameBytes)

	var (
		probe, footer [fixedWALWitnessSize]byte
		padding       [fixedWALAlignment - 1]byte
		scratch       []byte
		logical       int64
		lastLSN       uint64
		lastExtentEnd = int64(fixedWALHeaderSize)
		sawCleanEnd   bool
		hasIntactRel  bool
	)
	inspectTruncatedExtentHeader := func(pos int64) (hasNonRelaxed, hasTailEnv bool, lsn uint64, readErr error) {
		if limit-pos < fixedWALWitnessSize+segmentHeaderSize+56 {
			return false, false, 0, nil
		}
		var hdr [segmentHeaderSize + 56]byte
		if _, rerr := file.ReadAt(hdr[:], pos+fixedWALWitnessSize); rerr != nil {
			if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
				return false, false, 0, nil
			}
			return false, false, 0, rerr
		}
		env, derr := decodeCommandFrameV2TailIdentity(hdr[segmentHeaderSize:])
		if derr != nil || validateCommandEnvelopeV2Identity(env) != nil {
			return false, false, 0, nil
		}
		if env.DurabilityClass != CommandDurabilityRelaxed {
			return true, true, env.LSN, nil
		}
		return false, true, env.LSN, nil
	}
	checkNoSurvivingExtentsAfter := func(startPos int64) error {
		if startPos >= limit {
			return nil
		}
		// Scan [startPos, limit) for any surviving current-identity extent or
		// footer witness (both TDBWAL3 and TDBWAL4).
		if wErr := ensureNoCurrentIdentityWitnessBeyond(file, identity, startPos, limit); wErr != nil {
			summary.Inconclusive = true
			return nil
		}
		if !isV4 {
			// On zero-initialized TDBWAL3 reserves, probe immediately past a
			// zeroed witness at startPos for an intact V2 durable frame header
			// (TDBWAL4 may retain stale prior-incarnation frame bytes past its
			// 96-byte stop-witness and is fenced by 128-bit witness identity).
			hasNonRelaxed, _, _, herr := inspectTruncatedExtentHeader(startPos)
			if herr != nil {
				return herr
			}
			if hasNonRelaxed {
				summary.HasNonRelaxedFrame = true
				return nil
			}
			// Also reject any post-gap command-frame or extent/footer magic on
			// TDBWAL3 (e.g. a durable extent whose witness and footer were
			// damaged) while tolerating non-magic trailing reserve noise on
			// covered pure-relaxed segments.
			const (
				chunkSize = int64(64 << 10)
				overlap   = int64(8)
			)
			buf := make([]byte, int(min(chunkSize+overlap, limit-startPos)))
			for off := startPos; off < limit; {
				n := int(min(int64(len(buf)), limit-off))
				if _, rerr := file.ReadAt(buf[:n], off); rerr != nil {
					if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
						summary.Inconclusive = true
						return nil
					}
					return rerr
				}
				window := buf[:n]
				if bytes.Contains(window, commandFrameMagic[:]) ||
					bytes.Contains(window, fixedWALExtentMagic[:]) ||
					bytes.Contains(window, fixedWALEndMagic[:]) {
					summary.Inconclusive = true
					return nil
				}
				if off+int64(n) >= limit {
					break
				}
				off += int64(n) - overlap
			}
		}
		return nil
	}
	for pos := int64(fixedWALHeaderSize); pos < limit; {
		if limit-pos < fixedWALWitnessSize {
			if err := checkNoSurvivingExtentsAfter(pos); err != nil {
				return summary, err
			}
			break
		}
		if _, err = file.ReadAt(probe[:], pos); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				summary.Inconclusive = true
				break
			}
			return summary, err
		}
		if allZeroBytes(probe[:]) || (isV4 && !bytes.Equal(probe[8:24], identity[:])) {
			if err := checkNoSurvivingExtentsAfter(pos); err != nil {
				return summary, err
			}
			if summary.HasNonRelaxedFrame {
				return summary, nil
			}
			if !summary.Inconclusive && (info.Size() == capacity || allZeroBytes(probe[:])) {
				sawCleanEnd = true
			}
			break
		}
		if !validFixedWALWitness(probe[:], fixedWALExtentMagic, identity, pos) {
			summary.Inconclusive = true
			break
		}
		start := int64(binary.LittleEndian.Uint64(probe[32:40]))
		length := int64(binary.LittleEndian.Uint64(probe[40:48]))
		end := int64(binary.LittleEndian.Uint64(probe[48:56]))
		wantFirst := binary.LittleEndian.Uint64(probe[56:64])
		wantLast := binary.LittleEndian.Uint64(probe[64:72])
		wantExtentCRC := binary.LittleEndian.Uint32(probe[72:76])
		witnessFlags := probe[fixedWALWitnessFlagsOffset]
		if witnessFlags == fixedWALWitnessFlagDurable {
			summary.HasNonRelaxedFrame = true
			return summary, nil
		}
		witnessAllRelaxed := witnessFlags == fixedWALWitnessFlagAllRelaxed
		remainingCap := capacity - pos
		if remainingCap < 2*fixedWALWitnessSize || length <= 0 || length > remainingCap-2*fixedWALWitnessSize || uint64(length) > uint64(^uint(0)>>1) {
			summary.Inconclusive = true
			break
		}
		footerOffset := fixedWALAlign(pos + fixedWALWitnessSize + length)
		if footerOffset > capacity-fixedWALWitnessSize {
			summary.Inconclusive = true
			break
		}
		if start != logical || end != footerOffset+fixedWALWitnessSize || end > capacity || end <= pos || wantFirst == 0 || wantLast < wantFirst {
			summary.Inconclusive = true
			break
		}
		if relaxedFrontier > 0 && pos < relaxedFrontier && end > relaxedFrontier {
			summary.Inconclusive = true
			break
		}
		if lastLSN != 0 && wantFirst <= lastLSN {
			summary.Inconclusive = true
		}
		if wantLast > lastLSN {
			lastLSN = wantLast
		}
		if wantLast > summary.MaxValidLSN {
			summary.MaxValidLSN = wantLast
		}
		if end > limit {
			// File was truncated mid-extent; probe any intact leading V2 header
			// to catch durable frames, and mark Inconclusive because bytes in
			// [limit, capacity) are missing and could have held a later durable
			// extent.
			hasNonRelaxed, _, tailLSN, herr := inspectTruncatedExtentHeader(pos)
			if herr != nil {
				return summary, herr
			}
			if hasNonRelaxed {
				summary.HasNonRelaxedFrame = true
				return summary, nil
			}
			if tailLSN > summary.MaxValidLSN {
				summary.MaxValidLSN = tailLSN
			}
			summary.Inconclusive = true
			break
		}
		paddingBytes := int(footerOffset - pos - fixedWALWitnessSize - length)
		if paddingBytes > 0 {
			if _, err = file.ReadAt(padding[:paddingBytes], pos+fixedWALWitnessSize+length); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					summary.Inconclusive = true
					break
				}
				return summary, err
			}
		}
		if _, err = file.ReadAt(footer[:], footerOffset); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				summary.Inconclusive = true
				break
			}
			return summary, err
		}
		// Reject any intact current-identity footer that contradicts the
		// validated extent header witness (matching loadFixedWAL's CRC check).
		footerIntactCurrent := bytes.Equal(footer[:8], fixedWALEndMagic[:]) &&
			(!isV4 || bytes.Equal(footer[8:24], identity[:])) &&
			binary.LittleEndian.Uint32(footer[92:96]) == crc.Checksum(footer[:92])
		footerMismatch := footerIntactCurrent && !validFixedWALFooterForHeader(probe[:], footer[:])
		if footerMismatch {
			summary.Inconclusive = true
		}
		first, last, extentCRC, hasNonRelaxed, tailLSN, frameErr, ioErr := inspectFixedWALExtentFramesFromFile(file, pos+fixedWALWitnessSize, length, frameCap, &scratch)
		if ioErr != nil {
			return summary, ioErr
		}
		if hasNonRelaxed {
			summary.HasNonRelaxedFrame = true
			return summary, nil
		}
		if last > summary.MaxValidLSN {
			summary.MaxValidLSN = last
		}
		if tailLSN > summary.MaxValidLSN {
			summary.MaxValidLSN = tailLSN
		}
		if frameErr == nil {
			paddingOK := paddingBytes == 0 || allZeroBytes(padding[:paddingBytes])
			if extentCRC != wantExtentCRC || first != wantFirst || last != wantLast || !paddingOK {
				summary.Inconclusive = true
			} else if !footerMismatch {
				hasIntactRel = true
			}
		} else {
			// A checksum-failing or malformed frame cannot be proved relaxed
			// from unverified payload bytes alone; require CRC-authenticated
			// witnessAllRelaxed metadata and witness-consistent LSN evidence.
			if !witnessAllRelaxed {
				summary.Inconclusive = true
			} else if (first > 0 && first != wantFirst) ||
				last > wantLast ||
				(tailLSN > 0 && (tailLSN < wantFirst || tailLSN > wantLast || (wantFirst == wantLast && tailLSN != wantFirst) || (last > 0 && tailLSN <= last))) {
				summary.Inconclusive = true
			}
		}
		logical += length
		lastExtentEnd = end
		pos = end
	}
	if info.Size() > capacity {
		summary.Inconclusive = true
	} else if info.Size() < capacity {
		// A truncated fixed-WAL container can only be considered conclusive if
		// we observed intact relaxed extents followed by a full 96-byte
		// stop-witness strictly before EOF (with no surviving witnesses beyond
		// it and without cutting before relaxedFrontier).
		if !sawCleanEnd || !hasIntactRel || (relaxedFrontier > 0 && lastExtentEnd < relaxedFrontier) {
			summary.Inconclusive = true
		}
	}
	return summary, nil
}

func probeFixedWALFrameTailIdentityAt(file *os.File, frameOffset, remaining int64) (env CommandEnvelope, ok bool) {
	if remaining < segmentHeaderSize+56 {
		return CommandEnvelope{}, false
	}
	var hdr [56]byte
	if _, err := file.ReadAt(hdr[:], frameOffset+segmentHeaderSize); err != nil {
		return CommandEnvelope{}, false
	}
	e, err := decodeCommandFrameV2TailIdentity(hdr[:])
	if err != nil || validateCommandEnvelopeV2Identity(e) != nil {
		return CommandEnvelope{}, false
	}
	return e, true
}

func inspectFixedWALExtentFramesFromFile(file *os.File, extentOffset, extentLen, maxFrameBytes int64, scratch *[]byte) (first, last uint64, extentCRC uint32, hasNonRelaxed bool, tailLSN uint64, err, ioErr error) {
	haveCRC := false
	cur := extentOffset
	rem := extentLen
	var segHdr [segmentHeaderSize]byte
	for rem > 0 {
		if rem < segmentHeaderSize {
			return first, last, extentCRC, false, tailLSN, ErrCommandWALTerminalTail, nil
		}
		if _, rerr := file.ReadAt(segHdr[:], cur); rerr != nil {
			if !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
				return first, last, extentCRC, false, tailLSN, nil, rerr
			}
			return first, last, extentCRC, false, tailLSN, ErrCommandWALTerminalTail, nil
		}
		length := int64(binary.LittleEndian.Uint32(segHdr[:4]))
		wantCRC := binary.LittleEndian.Uint32(segHdr[4:8])
		if length <= 0 || length > rem-segmentHeaderSize || (maxFrameBytes > 0 && length > maxFrameBytes) || uint64(length) > uint64(^uint(0)>>1) {
			if env, ok := probeFixedWALFrameTailIdentityAt(file, cur, rem); ok {
				if env.DurabilityClass != CommandDurabilityRelaxed {
					return first, last, extentCRC, true, env.LSN, ErrCommandWALTerminalTail, nil
				}
				return first, last, extentCRC, false, env.LSN, ErrCommandWALTerminalTail, nil
			}
			return first, last, extentCRC, false, tailLSN, ErrCommandWALTerminalTail, nil
		}
		if cap(*scratch) < int(length) {
			*scratch = make([]byte, int(length))
		}
		payload := (*scratch)[:int(length)]
		if _, rerr := file.ReadAt(payload, cur+segmentHeaderSize); rerr != nil {
			if !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
				return first, last, extentCRC, false, tailLSN, nil, rerr
			}
			if env, ok := probeFixedWALFrameTailIdentityAt(file, cur, rem); ok {
				if env.DurabilityClass != CommandDurabilityRelaxed {
					return first, last, extentCRC, true, env.LSN, ErrCorrupt, nil
				}
				return first, last, extentCRC, false, env.LSN, ErrCorrupt, nil
			}
			return first, last, extentCRC, false, tailLSN, ErrCorrupt, nil
		}
		payloadCRC := crc.Checksum(payload)
		if payloadCRC != wantCRC {
			if env, ok := probeFixedWALFrameTailIdentityAt(file, cur, rem); ok {
				if env.DurabilityClass != CommandDurabilityRelaxed {
					return first, last, extentCRC, true, env.LSN, ErrCorrupt, nil
				}
				return first, last, extentCRC, false, env.LSN, ErrCorrupt, nil
			}
			return first, last, extentCRC, false, tailLSN, ErrCorrupt, nil
		}
		env, e := decodeCommandFrame(payload, true)
		if e != nil {
			if tailEnv, ok := probeFixedWALFrameTailIdentityAt(file, cur, rem); ok {
				if tailEnv.DurabilityClass != CommandDurabilityRelaxed {
					return first, last, extentCRC, true, tailEnv.LSN, e, nil
				}
				return first, last, extentCRC, false, tailEnv.LSN, e, nil
			}
			return first, last, extentCRC, false, tailLSN, e, nil
		}
		if env.DurabilityClass != CommandDurabilityRelaxed {
			return first, last, extentCRC, true, env.LSN, nil, nil
		}
		if first == 0 {
			first = env.LSN
		}
		if last != 0 && env.LSN <= last {
			return first, last, extentCRC, false, tailLSN, ErrCommandWALDuplicateLSN, nil
		}
		last = env.LSN
		frameLen := segmentHeaderSize + int(length)
		frameCRC := crc32IEEECombine(crc.Checksum(segHdr[:]), payloadCRC, int(length))
		if !haveCRC {
			extentCRC = frameCRC
			haveCRC = true
		} else {
			extentCRC = crc32IEEECombine(extentCRC, frameCRC, frameLen)
		}
		cur += int64(frameLen)
		rem -= int64(frameLen)
	}
	return first, last, extentCRC, false, last, nil, nil
}

// loadFixedWAL returns nil for the original stream format. For containers every
// reserve byte is examined: a zero header is never an EOF decision by itself.
func loadFixedWAL(file *os.File) (*fixedWAL, []byte, error) {
	fixed, err := HasFixedWALMagic(file)
	if err != nil || !fixed {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, err
	}
	if info.Size() < fixedWALHeaderSize {
		return nil, nil, ErrCorrupt
	}
	header := make([]byte, fixedWALHeaderSize)
	if _, err = file.ReadAt(header, 0); err != nil {
		return nil, nil, err
	}
	isV4 := isFixedWALV4Magic(header)
	capacity := int64(binary.LittleEndian.Uint64(header[24:32]))
	relaxedFrontier := int64(binary.LittleEndian.Uint64(header[fixedWALRelaxedFrontierOffset : fixedWALRelaxedFrontierOffset+8]))
	storeID, storeIDErr := decodeFixedWALStoreIDHeader(header)
	if storeIDErr != nil {
		return nil, nil, storeIDErr
	}
	if capacity != info.Size() || capacity < fixedWALHeaderSize || crc.Checksum(header[:32]) != binary.LittleEndian.Uint32(header[32:36]) ||
		!allZeroBytes(header[36:fixedWALRelaxedFrontierOffset]) || !allZeroBytes(header[fixedWALStoreIDEndOffset:]) {
		return nil, nil, ErrCorrupt
	}
	if isV4 && allZeroBytes(header[8:24]) {
		return nil, nil, ErrCorrupt
	}
	if relaxedFrontier != 0 && (relaxedFrontier < fixedWALHeaderSize || relaxedFrontier > capacity || relaxedFrontier%32 != 0) {
		return nil, nil, ErrCorrupt
	}
	state := &fixedWAL{storeID: storeID, capacity: capacity, physical: fixedWALHeaderSize, relaxedFrontier: relaxedFrontier, v4: isV4}
	copy(state.identity[:], header[8:24])
	if mapped, mapErr := mapFixedWALReadOnly(file, capacity); mapErr == nil && int64(len(mapped)) >= capacity {
		defer unmapFixedWAL(mapped)
		return loadFixedWALMapped(state, mapped[:capacity])
	}
	// Keep all validation on this exact descriptor and captured capacity. A
	// scan owns its cursor and payload scratch; no bytes escape into the extent
	// index or incomplete-frame identities. Buffering removes per-witness reads
	// without treating initialized reserve as an implicit end marker.
	// readFixedWALFull preserves the exact-read error identity of file.ReadAt.
	section := io.NewSectionReader(file, fixedWALHeaderSize, capacity-fixedWALHeaderSize)
	input := acquireFixedWALReadBuf(section)
	defer releaseFixedWALReadBuf(input)
	var (
		payload      []byte
		payloadLease *fixedWALExtentBufLease
	)
	defer func() {
		releaseFixedWALExtentBuf(payloadLease)
	}()
	// io.Reader and the checksum implementation may retain these addresses in
	// compiler escape analysis. Own them once per scan, not once per extent.
	var probe, footer [fixedWALWitnessSize]byte
	var padding [fixedWALAlignment - 1]byte
	for pos := int64(fixedWALHeaderSize); pos < capacity; {
		if state.v4 && capacity-pos < 2*fixedWALWitnessSize {
			break
		}
		// Read a bounded reserve window, rather than allocating physical capacity.
		clear(probe[:])
		count := min(int64(len(probe)), capacity-pos)
		if _, err = readFixedWALFull(input, probe[:count]); err != nil {
			return nil, nil, err
		}
		if allZeroBytes(probe[:count]) {
			if state.v4 {
				break
			}
			// Full remainder scan detects a lost header, stale suffix, or unknown data.
			for off := pos + count; off < capacity; {
				size := int(min(int64(fixedWALReadBufferSize), capacity-off))
				block, readErr := input.Peek(size)
				if readErr != nil {
					return nil, nil, readErr
				}
				// Count uses the standard library's byte scan rather than one
				// instrumented Go read per byte across the initialized reserve.
				// Every byte remains covered by the corruption check.
				if bytes.Count(block, []byte{0}) != size {
					return nil, nil, fmt.Errorf("%w: fixed WAL occupied bytes after gap at %d", ErrCorrupt, pos)
				}
				if _, err = input.Discard(size); err != nil {
					return nil, nil, err
				}
				off += int64(size)
			}
			break
		}
		if state.v4 && (count < fixedWALWitnessSize || !bytes.Equal(probe[8:24], state.identity[:])) {
			break
		}
		uncommittedTail := state.relaxedFrontier > 0 && pos == state.relaxedFrontier
		if !validFixedWALWitness(probe[:], fixedWALExtentMagic, state.identity, pos) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, fmt.Errorf("%w: fixed WAL start at %d", ErrCorrupt, pos)
		}
		start := int64(binary.LittleEndian.Uint64(probe[32:40]))
		length := int64(binary.LittleEndian.Uint64(probe[40:48]))
		end := int64(binary.LittleEndian.Uint64(probe[48:56]))
		// Check bounds with subtraction before alignment/addition or allocation.
		// A valid witness CRC is integrity evidence, not a trusted memory size.
		remaining := capacity - pos
		if remaining < 2*fixedWALWitnessSize || length <= 0 || length > remaining-2*fixedWALWitnessSize || uint64(length) > uint64(^uint(0)>>1) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		footerOffset := fixedWALAlign(pos + fixedWALWitnessSize + length)
		if footerOffset > capacity-fixedWALWitnessSize {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		if start != state.logical || length <= 0 || end != fixedWALAlign(pos+fixedWALWitnessSize+length)+fixedWALWitnessSize || end > capacity || end < pos {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		if state.relaxedFrontier > 0 && pos < state.relaxedFrontier && end > state.relaxedFrontier {
			return nil, nil, ErrCorrupt
		}
		if int64(cap(payload)) < length {
			releaseFixedWALExtentBuf(payloadLease)
			if int(length) >= fixedWALExtentBufPoolMinSize {
				payloadLease, payload = acquireFixedWALExtentBuf(int(length))
			} else {
				payloadLease = nil
				payload = make([]byte, int(length))
			}
		} else {
			payload = payload[:int(length)]
		}
		paddingBytes := int(footerOffset - pos - fixedWALWitnessSize - length)
		if length >= fixedWALReadBufferSize {
			if _, err = file.ReadAt(payload, pos+fixedWALWitnessSize); err != nil {
				return nil, nil, err
			}
			var tailBuf [fixedWALAlignment - 1 + fixedWALWitnessSize]byte
			tailLen := paddingBytes + fixedWALWitnessSize
			if _, err = file.ReadAt(tailBuf[:tailLen], pos+fixedWALWitnessSize+length); err != nil {
				return nil, nil, err
			}
			copy(padding[:paddingBytes], tailBuf[:paddingBytes])
			copy(footer[:], tailBuf[paddingBytes:tailLen])
			if _, err = section.Seek(end-fixedWALHeaderSize, io.SeekStart); err != nil {
				return nil, nil, err
			}
			input.Reset(section)
		} else {
			if _, err = readFixedWALFull(input, payload); err != nil {
				return nil, nil, err
			}
			if _, err = readFixedWALFull(input, padding[:paddingBytes]); err != nil {
				return nil, nil, err
			}
			if _, err = readFixedWALFull(input, footer[:]); err != nil {
				return nil, nil, err
			}
		}
		wantExtentCRC := binary.LittleEndian.Uint32(probe[72:76])
		if len(state.extents) == 0 && state.extentsPoolPtr == nil {
			est := 64
			if state.relaxedFrontier > fixedWALHeaderSize && end > pos {
				est = int((state.relaxedFrontier - fixedWALHeaderSize) / (end - pos))
				if est < 64 {
					est = 64
				} else if est > fixedWALReaderSlicePoolMaxCap {
					est = fixedWALReaderSlicePoolMaxCap
				}
			}
			state.acquireReaderSlices(est)
		}
		first, last, extentCRC, frames, frameErr := validateFixedWALFramesWithSummary(payload, start, state.validatedFrames)
		if frameErr == nil && extentCRC == wantExtentCRC {
			// Narrow C reconstructs redundant framing only after the entire
			// unchanged V2 frame, CRC, identity, and order have validated.
			if !validFixedWALFooterForHeader(probe[:], footer[:]) {
				if uncommittedTail {
					state.dirtyRelaxedTail = true
					break
				}
				if bytes.Equal(footer[:8], fixedWALEndMagic[:]) && (!state.v4 || bytes.Equal(footer[8:24], state.identity[:])) && binary.LittleEndian.Uint32(footer[92:96]) == crc.Checksum(footer[:92]) {
					return nil, nil, fmt.Errorf("%w: mismatched intact fixed WAL footer", ErrCorrupt)
				}
				if len(payload) < segmentHeaderSize+6 || binary.LittleEndian.Uint16(payload[segmentHeaderSize+4:segmentHeaderSize+6]) != CommandFrameVersionV2 {
					return nil, nil, ErrCorrupt
				}
				state.reconstructedFooters++
			}
			state.validatedFrames = frames
		} else {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			dataComplete := crc.Checksum(payload) == wantExtentCRC
			if !dataComplete {
				// Only a positively bounded new extent whose end is still exactly
				// initialized reserve (or stale non-current-identity bytes for
				// TDBWAL4) can represent an interrupted relaxed or durable frame.
				// An intact or partly written current-identity end plus damaged data stays corrupt.
				if state.v4 {
					if bytes.Equal(footer[8:24], state.identity[:]) {
						return nil, nil, ErrCorrupt
					}
				} else if !allZeroBytes(footer[:]) {
					return nil, nil, ErrCorrupt
				}
				if len(payload) < segmentHeaderSize+56 || int(binary.LittleEndian.Uint32(payload[:4])) != len(payload)-segmentHeaderSize {
					return nil, nil, ErrCorrupt
				}
				env, e := decodeCommandFrameV2TailIdentity(payload[segmentHeaderSize:])
				if e != nil {
					return nil, nil, e
				}
				if env.DurabilityClass != CommandDurabilityRelaxed && env.DurabilityClass != CommandDurabilityDurable {
					return nil, nil, ErrCorrupt
				}
				witnessFlags := probe[fixedWALWitnessFlagsOffset]
				if (witnessFlags == fixedWALWitnessFlagAllRelaxed && env.DurabilityClass != CommandDurabilityRelaxed) ||
					(witnessFlags == fixedWALWitnessFlagDurable && env.DurabilityClass != CommandDurabilityDurable) {
					return nil, nil, ErrCorrupt
				}
				if e = validateCommandEnvelopeV2Identity(env); e != nil {
					return nil, nil, e
				}
				first, last = env.LSN, env.LSN
				if state.incomplete == nil {
					state.incomplete = make(map[int64]*CommandWALIncompleteFrame)
				}
				state.incomplete[start] = &CommandWALIncompleteFrame{Envelope: env, EndOffset: start + length}
			} else if frameErr != nil {
				return nil, nil, frameErr
			} else {
				return nil, nil, ErrCorrupt
			}
		}
		if first != binary.LittleEndian.Uint64(probe[56:64]) || last != binary.LittleEndian.Uint64(probe[64:72]) {
			return nil, nil, ErrCorrupt
		}
		if state.lastLSN != 0 && first <= state.lastLSN {
			return nil, nil, ErrCommandWALDuplicateLSN
		}
		if !allZeroBytes(padding[:paddingBytes]) && (!state.v4 || state.incomplete[start] == nil) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		state.extents = append(state.extents, fixedWALExtent{pos, start, length, end})
		state.logical += length
		state.physical = end
		state.lastLSN = last
		pos = end
	}
	if !state.dirtyRelaxedTail && !state.v4 {
		state.tailZeroed = true
	}
	return state, nil, nil
}

func loadFixedWALMapped(state *fixedWAL, mapped []byte) (_ *fixedWAL, _ []byte, retErr error) {
	defer func() {
		if retErr != nil {
			state.releaseReaderSlices()
		}
	}()
	capacity := state.capacity
	startPos := int64(fixedWALHeaderSize)

	// Parallel fast path for intact multi-extent fixed WAL containers: walk
	// extent witnesses sequentially (O(extents)), verify footer CRCs and frame
	// CRCs/payloads across up to 8 workers in contiguous chunks with inline
	// single-frame results (zero per-extent slice allocations), and fall back
	// to the exact sequential loop at the first non-intact, uncommitted, or
	// mismatched extent so all recovery/corruption semantics remain identical.
	if procs := runtime.GOMAXPROCS(0); procs > 1 {
		var cands []fixedWALMappedCandidate
		var candsPoolPtr *[]fixedWALMappedCandidate
		scanPos := startPos
		scanLogical := int64(0)
		for scanPos < capacity {
			if state.v4 && capacity-scanPos < 2*fixedWALWitnessSize {
				break
			}
			count := min(int64(fixedWALWitnessSize), capacity-scanPos)
			probe := mapped[scanPos : scanPos+count]
			if probe[0] == 0 && allZeroBytes(probe) {
				break
			}
			if state.v4 && (count < fixedWALWitnessSize || !bytes.Equal(probe[8:24], state.identity[:])) {
				break
			}
			if state.relaxedFrontier > 0 && scanPos == state.relaxedFrontier {
				break
			}
			if !validFixedWALWitnessPrefix(probe, fixedWALExtentMagic, state.identity, scanPos) {
				break
			}
			start := int64(binary.LittleEndian.Uint64(probe[32:40]))
			length := int64(binary.LittleEndian.Uint64(probe[40:48]))
			end := int64(binary.LittleEndian.Uint64(probe[48:56]))
			remaining := capacity - scanPos
			if remaining < 2*fixedWALWitnessSize || length <= 0 || length > remaining-2*fixedWALWitnessSize || uint64(length) > uint64(^uint(0)>>1) {
				break
			}
			footerOffset := fixedWALAlign(scanPos + fixedWALWitnessSize + length)
			if footerOffset > capacity-fixedWALWitnessSize {
				break
			}
			if start != scanLogical || end != footerOffset+fixedWALWitnessSize || end > capacity || end < scanPos {
				break
			}
			if state.relaxedFrontier > 0 && scanPos < state.relaxedFrontier && end > state.relaxedFrontier {
				break
			}
			if cands == nil {
				est := 64
				if state.relaxedFrontier > fixedWALHeaderSize && end > scanPos {
					est = int((state.relaxedFrontier - fixedWALHeaderSize) / (end - scanPos))
					if est < 64 {
						est = 64
					} else if est > fixedWALReaderSlicePoolMaxCap {
						est = fixedWALReaderSlicePoolMaxCap
					}
				}
				cands, candsPoolPtr = acquireFixedWALMappedCandidates(est)
			}
			cands = append(cands, fixedWALMappedCandidate{
				pos:           scanPos,
				start:         start,
				length:        length,
				end:           end,
				wantExtentCRC: binary.LittleEndian.Uint32(probe[72:76]),
				wantFirst:     binary.LittleEndian.Uint64(probe[56:64]),
				wantLast:      binary.LittleEndian.Uint64(probe[64:72]),
			})
			scanLogical += length
			scanPos = end
		}
		if cands != nil {
			defer func() { releaseFixedWALMappedCandidates(cands, candsPoolPtr) }()
		}
		if len(cands) >= 4 {
			results, resultsPoolPtr := acquireFixedWALMappedResults(len(cands))
			defer releaseFixedWALMappedResults(results, resultsPoolPtr)
			workers := min(len(cands), min(procs, 8))
			const chunkSize = 64
			var wg sync.WaitGroup
			var cursor atomic.Int64
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						lo := int(cursor.Add(chunkSize) - chunkSize)
						if lo >= len(cands) {
							return
						}
						hi := min(lo+chunkSize, len(cands))
						for i := lo; i < hi; i++ {
							c := cands[i]
							probe := mapped[c.pos : c.pos+fixedWALWitnessSize]
							footerOffset := c.end - fixedWALWitnessSize
							padding := mapped[c.pos+fixedWALWitnessSize+c.length : footerOffset]
							if !validFixedWALWitnessBodyCRC(probe) || !allZeroBytes(padding) {
								results[i] = fixedWALMappedExtentResult{footerMismatch: true}
								continue
							}
							footer := mapped[footerOffset : footerOffset+fixedWALWitnessSize]
							if !validFixedWALFooterForHeader(probe, footer) {
								results[i] = fixedWALMappedExtentResult{footerMismatch: true}
								continue
							}
							payload := mapped[c.pos+fixedWALWitnessSize : c.pos+fixedWALWitnessSize+c.length]
							validateFixedWALExtentIntoResult(payload, c.start, &results[i])
						}
					}
				}()
			}
			wg.Wait()

			est := max(len(cands), 64)
			if est > fixedWALReaderSlicePoolMaxCap {
				est = fixedWALReaderSlicePoolMaxCap
			}
			state.acquireReaderSlices(est)
			for i, c := range cands {
				res := &results[i]
				if res.footerMismatch || res.err != nil || res.extentCRC != c.wantExtentCRC || res.first != c.wantFirst || res.last != c.wantLast {
					break
				}
				if state.lastLSN != 0 && res.first <= state.lastLSN {
					return nil, nil, ErrCommandWALDuplicateLSN
				}
				state.extents = append(state.extents, fixedWALExtent{c.pos, c.start, c.length, c.end})
				if res.hasSingle {
					state.validatedFrames = append(state.validatedFrames, res.singleFrame)
				} else if len(res.extraFrames) > 0 {
					state.validatedFrames = append(state.validatedFrames, res.extraFrames...)
				}
				state.logical += c.length
				state.physical = c.end
				state.lastLSN = res.last
				startPos = c.end
			}
		}
	}

	for pos := startPos; pos < capacity; {
		if state.v4 && capacity-pos < 2*fixedWALWitnessSize {
			break
		}
		count := min(int64(fixedWALWitnessSize), capacity-pos)
		probe := mapped[pos : pos+count]
		if allZeroBytes(probe) {
			if state.v4 {
				break
			}
			rem := mapped[pos+count : capacity]
			if len(rem) > 0 && bytes.Count(rem, []byte{0}) != len(rem) {
				return nil, nil, fmt.Errorf("%w: fixed WAL occupied bytes after gap at %d", ErrCorrupt, pos)
			}
			break
		}
		if state.v4 && (count < fixedWALWitnessSize || !bytes.Equal(probe[8:24], state.identity[:])) {
			break
		}
		uncommittedTail := state.relaxedFrontier > 0 && pos == state.relaxedFrontier
		if !validFixedWALWitness(probe, fixedWALExtentMagic, state.identity, pos) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, fmt.Errorf("%w: fixed WAL start at %d", ErrCorrupt, pos)
		}
		start := int64(binary.LittleEndian.Uint64(probe[32:40]))
		length := int64(binary.LittleEndian.Uint64(probe[40:48]))
		end := int64(binary.LittleEndian.Uint64(probe[48:56]))
		remaining := capacity - pos
		if remaining < 2*fixedWALWitnessSize || length <= 0 || length > remaining-2*fixedWALWitnessSize || uint64(length) > uint64(^uint(0)>>1) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		footerOffset := fixedWALAlign(pos + fixedWALWitnessSize + length)
		if footerOffset > capacity-fixedWALWitnessSize {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		if start != state.logical || length <= 0 || end != fixedWALAlign(pos+fixedWALWitnessSize+length)+fixedWALWitnessSize || end > capacity || end < pos {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		if state.relaxedFrontier > 0 && pos < state.relaxedFrontier && end > state.relaxedFrontier {
			return nil, nil, ErrCorrupt
		}
		payload := mapped[pos+fixedWALWitnessSize : pos+fixedWALWitnessSize+length]
		padding := mapped[pos+fixedWALWitnessSize+length : footerOffset]
		footer := mapped[footerOffset : footerOffset+fixedWALWitnessSize]
		wantExtentCRC := binary.LittleEndian.Uint32(probe[72:76])
		if len(state.extents) == 0 && state.extentsPoolPtr == nil {
			est := 64
			if state.relaxedFrontier > fixedWALHeaderSize && end > pos {
				est = int((state.relaxedFrontier - fixedWALHeaderSize) / (end - pos))
				if est < 64 {
					est = 64
				} else if est > fixedWALReaderSlicePoolMaxCap {
					est = fixedWALReaderSlicePoolMaxCap
				}
			}
			state.acquireReaderSlices(est)
		}
		first, last, extentCRC, frames, frameErr := validateFixedWALFramesWithSummary(payload, start, state.validatedFrames)
		if frameErr == nil && extentCRC == wantExtentCRC {
			if !validFixedWALFooterForHeader(probe, footer) {
				if uncommittedTail {
					state.dirtyRelaxedTail = true
					break
				}
				if bytes.Equal(footer[:8], fixedWALEndMagic[:]) && (!state.v4 || bytes.Equal(footer[8:24], state.identity[:])) && binary.LittleEndian.Uint32(footer[92:96]) == crc.Checksum(footer[:92]) {
					return nil, nil, fmt.Errorf("%w: mismatched intact fixed WAL footer", ErrCorrupt)
				}
				if len(payload) < segmentHeaderSize+6 || binary.LittleEndian.Uint16(payload[segmentHeaderSize+4:segmentHeaderSize+6]) != CommandFrameVersionV2 {
					return nil, nil, ErrCorrupt
				}
				state.reconstructedFooters++
			}
			state.validatedFrames = frames
		} else {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			dataComplete := crc.Checksum(payload) == wantExtentCRC
			if !dataComplete {
				if state.v4 {
					if bytes.Equal(footer[8:24], state.identity[:]) {
						return nil, nil, ErrCorrupt
					}
				} else if !allZeroBytes(footer) {
					return nil, nil, ErrCorrupt
				}
				if len(payload) < segmentHeaderSize+56 || int(binary.LittleEndian.Uint32(payload[:4])) != len(payload)-segmentHeaderSize {
					return nil, nil, ErrCorrupt
				}
				env, e := decodeCommandFrameV2TailIdentity(payload[segmentHeaderSize:])
				if e != nil {
					return nil, nil, e
				}
				if env.DurabilityClass != CommandDurabilityRelaxed && env.DurabilityClass != CommandDurabilityDurable {
					return nil, nil, ErrCorrupt
				}
				witnessFlags := probe[fixedWALWitnessFlagsOffset]
				if (witnessFlags == fixedWALWitnessFlagAllRelaxed && env.DurabilityClass != CommandDurabilityRelaxed) ||
					(witnessFlags == fixedWALWitnessFlagDurable && env.DurabilityClass != CommandDurabilityDurable) {
					return nil, nil, ErrCorrupt
				}
				if e = validateCommandEnvelopeV2Identity(env); e != nil {
					return nil, nil, e
				}
				first, last = env.LSN, env.LSN
				if state.incomplete == nil {
					state.incomplete = make(map[int64]*CommandWALIncompleteFrame)
				}
				state.incomplete[start] = &CommandWALIncompleteFrame{Envelope: env, EndOffset: start + length}
			} else if frameErr != nil {
				return nil, nil, frameErr
			} else {
				return nil, nil, ErrCorrupt
			}
		}
		if first != binary.LittleEndian.Uint64(probe[56:64]) || last != binary.LittleEndian.Uint64(probe[64:72]) {
			return nil, nil, ErrCorrupt
		}
		if state.lastLSN != 0 && first <= state.lastLSN {
			return nil, nil, ErrCommandWALDuplicateLSN
		}
		if !allZeroBytes(padding) && (!state.v4 || state.incomplete[start] == nil) {
			if uncommittedTail {
				state.dirtyRelaxedTail = true
				break
			}
			return nil, nil, ErrCorrupt
		}
		state.extents = append(state.extents, fixedWALExtent{pos, start, length, end})
		state.logical += length
		state.physical = end
		state.lastLSN = last
		pos = end
	}
	if !state.dirtyRelaxedTail && !state.v4 {
		state.tailZeroed = true
	}
	return state, nil, nil
}
func validFixedWALWitnessPrefix(p []byte, magic [8]byte, identity [16]byte, physical int64) bool {
	return len(p) == fixedWALWitnessSize && bytes.Equal(p[:8], magic[:]) && bytes.Equal(p[8:24], identity[:]) && binary.LittleEndian.Uint64(p[24:32]) == uint64(physical)
}
func validFixedWALWitnessBodyCRC(p []byte) bool {
	flags := p[fixedWALWitnessFlagsOffset]
	return binary.LittleEndian.Uint32(p[92:96]) == crc.Checksum(p[:92]) &&
		(flags == 0 || flags == fixedWALWitnessFlagAllRelaxed || flags == fixedWALWitnessFlagDurable) &&
		allZeroBytes(p[fixedWALWitnessFlagsOffset+1:92])
}
func validFixedWALWitness(p []byte, magic [8]byte, identity [16]byte, physical int64) bool {
	return validFixedWALWitnessPrefix(p, magic, identity, physical) && validFixedWALWitnessBodyCRC(p)
}

// validFixedWALFooterForHeader reports whether footer is the exact canonical
// footer witness matching an already-validated header witness (probe).
// Caller must already have verified probe[:8] == fixedWALExtentMagic and
// probe[92:96] == crc.Checksum(probe[:92]).
func validFixedWALFooterForHeader(probe, footer []byte) bool {
	if len(probe) != fixedWALWitnessSize || len(footer) != fixedWALWitnessSize {
		return false
	}
	return bytes.Equal(footer[:8], fixedWALEndMagic[:]) &&
		bytes.Equal(footer[8:92], probe[8:92]) &&
		binary.LittleEndian.Uint32(footer[92:96]) == binary.LittleEndian.Uint32(probe[92:96])^fixedWALExtentToEndMagicCRCDiff
}
func validateFixedWALFrames(data []byte) (first, last uint64, err error) {
	first, last, _, _, err = validateFixedWALFramesWithSummary(data, -1, nil)
	return first, last, err
}

// validateFixedWALExtentIntoResult validates one fixed-WAL extent into dst,
// storing the common single-frame extent inline in dst.singleFrame with zero
// heap allocations and only allocating dst.extraFrames for multi-frame extents.
func validateFixedWALExtentIntoResult(data []byte, logicalBase int64, dst *fixedWALMappedExtentResult) {
	if len(data) < segmentHeaderSize {
		*dst = fixedWALMappedExtentResult{err: ErrCommandWALTerminalTail}
		return
	}
	length := int(binary.LittleEndian.Uint32(data[:4]))
	if length <= 0 || length > len(data)-segmentHeaderSize {
		*dst = fixedWALMappedExtentResult{err: ErrCommandWALTerminalTail}
		return
	}
	frameLen := segmentHeaderSize + length
	if frameLen == len(data) {
		payload := data[segmentHeaderSize:frameLen]
		payloadCRC := crc.Checksum(payload)
		if payloadCRC != binary.LittleEndian.Uint32(data[4:8]) {
			*dst = fixedWALMappedExtentResult{err: ErrCorrupt}
			return
		}
		env, e := decodeCommandFrame(payload, true)
		if e != nil {
			*dst = fixedWALMappedExtentResult{err: e}
			return
		}
		var frameCRC uint32
		if frameLen >= fixedWALExtentCRCCombineMinLen {
			frameCRC = crc32IEEECombine(crc.Checksum(data[:segmentHeaderSize]), payloadCRC, length)
		} else {
			frameCRC = crc.Checksum(data[:frameLen])
		}
		*dst = fixedWALMappedExtentResult{
			first:     env.LSN,
			last:      env.LSN,
			extentCRC: frameCRC,
			hasSingle: true,
			singleFrame: fixedWALValidatedFrame{
				logicalStart: logicalBase,
				logicalEnd:   logicalBase + int64(frameLen),
				payloadLen:   int64(length),
				lsn:          env.LSN,
			},
		}
		return
	}
	f, l, crcSum, frms, err := validateFixedWALFramesWithSummary(data, logicalBase, make([]fixedWALValidatedFrame, 0, 2))
	*dst = fixedWALMappedExtentResult{
		first:       f,
		last:        l,
		extentCRC:   crcSum,
		extraFrames: frms,
		err:         err,
	}
}

func validateFixedWALFramesWithSummary(data []byte, logicalBase int64, dst []fixedWALValidatedFrame) (first, last uint64, extentCRC uint32, frames []fixedWALValidatedFrame, err error) {
	frames = dst
	logicalOff := logicalBase
	haveCRC := false
	for len(data) > 0 {
		if len(data) < segmentHeaderSize {
			return 0, 0, 0, dst, ErrCommandWALTerminalTail
		}
		length := int(binary.LittleEndian.Uint32(data[:4]))
		if length <= 0 || length > len(data)-segmentHeaderSize {
			return 0, 0, 0, dst, ErrCommandWALTerminalTail
		}
		payload := data[segmentHeaderSize : segmentHeaderSize+length]
		payloadCRC := crc.Checksum(payload)
		if payloadCRC != binary.LittleEndian.Uint32(data[4:8]) {
			return 0, 0, 0, dst, ErrCorrupt
		}
		// Only the LSN escapes this validation pass. Keep the full decoder's
		// integrity checks while borrowing bytes owned by this call's input.
		env, e := decodeCommandFrame(payload, true)
		if e != nil {
			return 0, 0, 0, dst, e
		}
		if first == 0 {
			first = env.LSN
		}
		if last != 0 && env.LSN <= last {
			return 0, 0, 0, dst, ErrCommandWALDuplicateLSN
		}
		last = env.LSN
		frameLen := segmentHeaderSize + length
		var frameCRC uint32
		if frameLen >= fixedWALExtentCRCCombineMinLen {
			frameCRC = crc32IEEECombine(crc.Checksum(data[:segmentHeaderSize]), payloadCRC, length)
		} else {
			frameCRC = crc.Checksum(data[:frameLen])
		}
		if !haveCRC {
			extentCRC = frameCRC
			haveCRC = true
		} else {
			extentCRC = crc32IEEECombine(extentCRC, frameCRC, frameLen)
		}
		if dst != nil || logicalBase >= 0 {
			frames = append(frames, fixedWALValidatedFrame{
				logicalStart: logicalOff,
				logicalEnd:   logicalOff + int64(frameLen),
				payloadLen:   int64(length),
				lsn:          env.LSN,
			})
		}
		logicalOff += int64(frameLen)
		data = data[frameLen:]
	}
	return first, last, extentCRC, frames, nil
}

func validateTrustedFixedWALFrames(data []byte) error {
	var last uint64
	for len(data) > 0 {
		if len(data) < segmentHeaderSize {
			return ErrCommandWALTerminalTail
		}
		length := int(binary.LittleEndian.Uint32(data[:4]))
		if length < commandFrameHeaderSize || length > len(data)-segmentHeaderSize {
			return ErrCommandWALTerminalTail
		}
		payload := data[segmentHeaderSize : segmentHeaderSize+length]
		if crc.Checksum(payload) != binary.LittleEndian.Uint32(data[4:8]) {
			return ErrCorrupt
		}
		lsn := binary.LittleEndian.Uint64(payload[20:28])
		if lsn == 0 {
			return ErrCorrupt
		}
		if last != 0 && lsn <= last {
			return ErrCommandWALDuplicateLSN
		}
		last = lsn
		data = data[segmentHeaderSize+length:]
	}
	return nil
}

// flushExtent emits exactly one frame from flush's fully validated, exclusively
// owned pending buffer. Its caller supplies the validated frame's common V1/V2
// LSN; no borrowed decoder state or mutable scratch escapes the synchronous write.
func (state *fixedWAL) flushExtent(w *Writer, frame []byte, lsn uint64) error {
	end, geometryErr := fixedWALExtentEnd(state.physical, int64(len(frame)))
	if geometryErr != nil {
		return geometryErr
	}
	if end > state.capacity {
		return fmt.Errorf("commitlog: initialized WAL capacity exhausted")
	}
	var frameCRC uint32
	if len(frame) >= fixedWALExtentCRCCombineMinLen {
		// flush() already validated frame[4:8] == crc.Checksum(frame[segmentHeaderSize:]),
		// so combine the 8-byte header CRC with the validated payload CRC in O(1).
		frameCRC = crc32IEEECombine(crc.Checksum(frame[:segmentHeaderSize]), binary.LittleEndian.Uint32(frame[4:8]), len(frame)-segmentHeaderSize)
	} else {
		frameCRC = crc.Checksum(frame)
	}
	imageSize := int(end - state.physical)
	relaxedFrame := isRelaxedFixedWALFrame(frame)
	if int64(len(state.mmap)) >= end && relaxedFrame {
		if state.relaxedFrontier != state.physical {
			storeFixedWALRelaxedFrontier(state.mmap, state.physical)
			state.relaxedFrontier = state.physical
		}
		image := state.mmap[state.physical:end]
		header := image[:fixedWALWitnessSize]
		copy(header, fixedWALExtentMagic[:])
		copy(header[8:24], state.identity[:])
		binary.LittleEndian.PutUint64(header[24:32], uint64(state.physical))
		binary.LittleEndian.PutUint64(header[32:40], uint64(state.logical))
		binary.LittleEndian.PutUint64(header[40:48], uint64(len(frame)))
		binary.LittleEndian.PutUint64(header[48:56], uint64(end))
		binary.LittleEndian.PutUint64(header[56:64], lsn)
		binary.LittleEndian.PutUint64(header[64:72], lsn)
		binary.LittleEndian.PutUint32(header[72:76], frameCRC)
		header[fixedWALWitnessFlagsOffset] = fixedWALWitnessFlagAllRelaxed
		if !state.tailZeroed {
			clear(header[fixedWALWitnessFlagsOffset+1 : 92]) // Reserved witness bytes stay canonical.
		}
		headerCRC := crc.Checksum(header[:92])
		binary.LittleEndian.PutUint32(header[92:96], headerCRC)
		copy(image[fixedWALWitnessSize:], frame)
		padStart := fixedWALWitnessSize + len(frame)
		footerStart := len(image) - fixedWALWitnessSize
		if !state.tailZeroed && padStart < footerStart {
			clear(image[padStart:footerStart]) // Alignment padding stays canonical zero.
		}
		footer := image[footerStart:]
		if state.tailZeroed {
			copy(footer[:8], fixedWALEndMagic[:])
			copy(footer[8:fixedWALWitnessFlagsOffset+1], header[8:fixedWALWitnessFlagsOffset+1])
		} else {
			copy(footer, header)
			copy(footer, fixedWALEndMagic[:])
		}
		binary.LittleEndian.PutUint32(footer[92:96], headerCRC^fixedWALExtentToEndMagicCRCDiff)
		if state.v4 && !state.tailZeroed && end+fixedWALWitnessSize <= state.capacity && int64(len(state.mmap)) >= end+fixedWALWitnessSize {
			clear(state.mmap[end : end+fixedWALWitnessSize])
		}
		storeFixedWALRelaxedFrontier(state.mmap, end)
		state.relaxedFrontier = end
		state.mmapDirty = true
		w.observeWriteSyscalls(0, uint64(imageSize), 0, nil)
		state.logical += int64(len(frame))
		state.physical = end
		state.lastLSN = lsn
		return nil
	}
	stopWitnessSize := 0
	if state.v4 && !state.tailZeroed && end+fixedWALWitnessSize <= state.capacity {
		stopWitnessSize = fixedWALWitnessSize
	}
	if fixedWALSupportsPwritev && len(frame) >= 4096 {
		var header [fixedWALWitnessSize]byte
		copy(header[:], fixedWALExtentMagic[:])
		copy(header[8:24], state.identity[:])
		binary.LittleEndian.PutUint64(header[24:32], uint64(state.physical))
		binary.LittleEndian.PutUint64(header[32:40], uint64(state.logical))
		binary.LittleEndian.PutUint64(header[40:48], uint64(len(frame)))
		binary.LittleEndian.PutUint64(header[48:56], uint64(end))
		binary.LittleEndian.PutUint64(header[56:64], lsn)
		binary.LittleEndian.PutUint64(header[64:72], lsn)
		binary.LittleEndian.PutUint32(header[72:76], frameCRC)
		header[fixedWALWitnessFlagsOffset] = fixedWALExtentWitnessFlags(frame)
		headerCRC := crc.Checksum(header[:92])
		binary.LittleEndian.PutUint32(header[92:96], headerCRC)
		padLen := imageSize - 2*fixedWALWitnessSize - len(frame)
		var tail [fixedWALAlignment - 1 + 2*fixedWALWitnessSize]byte
		footer := tail[padLen : padLen+fixedWALWitnessSize]
		copy(footer, header[:])
		copy(footer, fixedWALEndMagic[:])
		binary.LittleEndian.PutUint32(footer[92:96], headerCRC^fixedWALExtentToEndMagicCRCDiff)
		tailLen := padLen + fixedWALWitnessSize + stopWitnessSize
		started := time.Now()
		syscalls, err := writeFixedAtParts(w.f, state.physical, header[:], frame, tail[:tailLen])
		if syscalls == 0 {
			syscalls = 1
		}
		w.observeWriteSyscalls(syscalls, uint64(imageSize+stopWitnessSize), time.Since(started), err)
		if err != nil {
			state.tailZeroed = false
			return err
		}
		if state.relaxedFrontier != 0 && len(state.mmap) >= fixedWALHeaderSize {
			storeFixedWALRelaxedFrontier(state.mmap, end)
			state.relaxedFrontier = end
			state.mmapDirty = true
		}
		state.logical += int64(len(frame))
		state.physical = end
		state.lastLSN = lsn
		return nil
	}
	// Flush has already copied the writer's buffered frames into pending.
	// Reuse its encode storage until synchronous WriteAt completes; captured
	// syncs retain the file and physical prefix, never this mutable scratch.
	writeSize := imageSize + stopWitnessSize
	var (
		image []byte
		lease *fixedWALExtentBufLease
	)
	if (w.commandBufRetain > 0 && writeSize > w.commandBufRetain) || (cap(w.scratch) < writeSize && writeSize >= fixedWALExtentBufPoolMinSize) {
		lease, image = acquireFixedWALExtentBuf(writeSize)
		if lease != nil {
			defer releaseFixedWALExtentBuf(lease)
		}
	} else {
		if cap(w.scratch) < writeSize {
			w.scratch = make([]byte, writeSize)
		}
		image = w.scratch[:writeSize]
	}
	header := image[:fixedWALWitnessSize]
	clear(header) // Reserved witness bytes stay canonical.
	copy(header, fixedWALExtentMagic[:])
	copy(header[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(header[24:32], uint64(state.physical))
	binary.LittleEndian.PutUint64(header[32:40], uint64(state.logical))
	binary.LittleEndian.PutUint64(header[40:48], uint64(len(frame)))
	binary.LittleEndian.PutUint64(header[48:56], uint64(end))
	binary.LittleEndian.PutUint64(header[56:64], lsn)
	binary.LittleEndian.PutUint64(header[64:72], lsn)
	binary.LittleEndian.PutUint32(header[72:76], frameCRC)
	header[fixedWALWitnessFlagsOffset] = fixedWALExtentWitnessFlags(frame)
	headerCRC := crc.Checksum(header[:92])
	binary.LittleEndian.PutUint32(header[92:96], headerCRC)
	copy(image[fixedWALWitnessSize:], frame)
	padStart := fixedWALWitnessSize + len(frame)
	footerStart := imageSize - fixedWALWitnessSize
	if padStart < footerStart {
		clear(image[padStart:footerStart]) // Alignment padding stays canonical zero.
	}
	footer := image[footerStart:imageSize]
	copy(footer, header)
	copy(footer, fixedWALEndMagic[:])
	binary.LittleEndian.PutUint32(footer[92:96], headerCRC^fixedWALExtentToEndMagicCRCDiff)
	if stopWitnessSize > 0 {
		clear(image[imageSize:writeSize])
	}
	started := time.Now()
	err := writeFixedAt(w.f, image, state.physical)
	w.observeWriteSyscalls(1, uint64(len(image)), time.Since(started), err)
	if err != nil {
		state.tailZeroed = false
		return err
	}
	if state.relaxedFrontier != 0 && len(state.mmap) >= fixedWALHeaderSize {
		storeFixedWALRelaxedFrontier(state.mmap, end)
		state.relaxedFrontier = end
		state.mmapDirty = true
	}
	state.logical += int64(len(frame))
	state.physical = end
	state.lastLSN = lsn
	return nil
}

func (w *Writer) flushFixed() error {
	if w.fixed == nil {
		return nil
	}
	if err := w.fixed.flush(w); err != nil {
		return w.poisonCommandBuffer(err)
	}
	return nil
}

// tryFlushFixedDSync attempts Path A fused write+sync via pwritev2(RWF_DSYNC)
// for a single pending fixed-WAL extent when all safety preconditions hold:
//   - active fixed container with no prior unsynced bytes before state.physical
//   - per-writer dsync support not latched false
//   - no pending directory sync, dirty mmap, or relaxed frontier header update
//   - durabilitycut disabled and default commitlog syncFn active
//   - pending buffer contains exactly one complete frame fitting in capacity
//
// Returns (true, nil) when the extent was durably written and synced in one
// fused syscall so Writer.Sync can skip the trailing fdatasync.
func (w *Writer) tryFlushFixedDSync() (bool, error) {
	if w == nil || w.f == nil || w.fixed == nil || w.dsyncUnsupported || w.dirSyncPending {
		return false, nil
	}
	if durabilitycut.Enabled() || !isDefaultCommitlogSyncFn(w.syncFn) {
		return false, nil
	}
	state := w.fixed
	if state.mmapDirty || state.relaxedFrontier != 0 || len(state.pending) < segmentHeaderSize {
		return false, nil
	}
	frameSize := segmentHeaderSize + int(binary.LittleEndian.Uint32(state.pending[:4]))
	if frameSize != len(state.pending) {
		return false, nil
	}
	end, geometryErr := fixedWALExtentEnd(state.physical, int64(frameSize))
	if geometryErr != nil || end > state.capacity {
		return false, nil
	}
	if err := w.waitPendingMmapSync(); err != nil {
		return false, err
	}
	if state.mmapDirty {
		return false, nil
	}
	// Ensure zero unsynced bytes precede state.physical; RWF_DSYNC only
	// guarantees durability of the written extent [state.physical, end).
	if w.journalFileSync != nil {
		if err := w.journalFileSync.err(); err != nil {
			return false, err
		}
		if state.syncedPhysical < state.physical &&
			(w.segmentSeq == 0 || !w.journalFileSync.alreadySynced(w.segmentSeq, uint64(state.physical))) {
			return false, nil
		}
	} else if state.syncedPhysical < state.physical {
		return false, nil
	}

	// Validate the pending frame using the exact same checks as fixedWAL.flush.
	state.extents = nil
	state.validatedFrames = nil
	if state.pendingTrustedEnd == len(state.pending) {
		if err := validateTrustedFixedWALFrames(state.pending); err != nil {
			return false, w.poisonCommandBuffer(err)
		}
	} else if _, _, err := validateFixedWALFrames(state.pending); err != nil {
		return false, w.poisonCommandBuffer(err)
	}

	// Probe kernel/filesystem RWF_DSYNC support once per writer with a
	// non-empty idempotent 1-byte header write before issuing any data write.
	// Unsupported kernels/filesystems (EOPNOTSUPP/EINVAL/ENOSYS) fall back
	// cleanly without poisoning fail-stop, while any hard I/O error on the
	// probe or any subsequent real data write is serialized through
	// journalFileSync to latch fail-stop and fire OnFileSyncError.
	if !w.dsyncProbed {
		w.dsyncProbed = true
		var supported bool
		probeErr := w.journalFileSync.runDSyncThrough(w.segmentSeq, 0, func() error {
			var perr error
			supported, perr = fixedWALProbePwritev2DSyncFn(w.f)
			return perr
		})
		if probeErr != nil {
			w.fileSyncErrors.Add(1)
			state.pendingLogical = 0
			state.pendingPhysical = 0
			state.pendingTrustedEnd = 0
			state.pendingTrustedLastLSN = 0
			return false, w.poisonCommandBuffer(probeErr)
		}
		if !supported {
			w.dsyncUnsupported = true
			return false, nil
		}
	}

	frame := state.pending
	lsn := binary.LittleEndian.Uint64(frame[segmentHeaderSize+20 : segmentHeaderSize+28])
	if err := state.flushExtentDSync(w, frame, lsn, end); err != nil {
		state.pendingLogical = 0
		state.pendingPhysical = 0
		state.pendingTrustedEnd = 0
		state.pendingTrustedLastLSN = 0
		return false, w.poisonCommandBuffer(err)
	}
	state.pending = state.pending[:0]
	state.pendingLogical = 0
	state.pendingPhysical = 0
	state.pendingTrustedEnd = 0
	state.pendingTrustedLastLSN = 0
	return true, nil
}

func (state *fixedWAL) flushExtentDSync(w *Writer, frame []byte, lsn uint64, end int64) error {
	var frameCRC uint32
	if len(frame) >= 2048 {
		frameCRC = crc32IEEECombine(crc.Checksum(frame[:segmentHeaderSize]), binary.LittleEndian.Uint32(frame[4:8]), len(frame)-segmentHeaderSize)
	} else {
		frameCRC = crc.Checksum(frame)
	}
	imageSize := int(end - state.physical)
	stopWitnessSize := 0
	if state.v4 && !state.tailZeroed && end+fixedWALWitnessSize <= state.capacity {
		stopWitnessSize = fixedWALWitnessSize
	}

	var header [fixedWALWitnessSize]byte
	copy(header[:], fixedWALExtentMagic[:])
	copy(header[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(header[24:32], uint64(state.physical))
	binary.LittleEndian.PutUint64(header[32:40], uint64(state.logical))
	binary.LittleEndian.PutUint64(header[40:48], uint64(len(frame)))
	binary.LittleEndian.PutUint64(header[48:56], uint64(end))
	binary.LittleEndian.PutUint64(header[56:64], lsn)
	binary.LittleEndian.PutUint64(header[64:72], lsn)
	binary.LittleEndian.PutUint32(header[72:76], frameCRC)
	header[fixedWALWitnessFlagsOffset] = fixedWALExtentWitnessFlags(frame)
	headerCRC := crc.Checksum(header[:92])
	binary.LittleEndian.PutUint32(header[92:96], headerCRC)

	padLen := imageSize - 2*fixedWALWitnessSize - len(frame)
	var tail [fixedWALAlignment - 1 + 2*fixedWALWitnessSize]byte
	footer := tail[padLen : padLen+fixedWALWitnessSize]
	copy(footer, header[:])
	copy(footer, fixedWALEndMagic[:])
	binary.LittleEndian.PutUint32(footer[92:96], headerCRC^fixedWALExtentToEndMagicCRCDiff)
	tailLen := padLen + fixedWALWitnessSize + stopWitnessSize

	var (
		syscalls  uint64
		elapsed   time.Duration
		attempted bool
	)
	err := w.journalFileSync.runDSyncThrough(w.segmentSeq, uint64(end), func() error {
		attempted = true
		started := time.Now()
		sc, werr := writeFixedAtPartsDSync(w.f, state.physical, header[:], frame, tail[:tailLen])
		elapsed = time.Since(started)
		syscalls = sc
		return werr
	})
	if !attempted {
		return err
	}
	if syscalls == 0 {
		syscalls = 1
	}
	w.observeWriteSyscalls(syscalls, uint64(imageSize+stopWitnessSize), elapsed, err)
	w.fileSyncCalls.Add(1)
	if ns := elapsed.Nanoseconds(); ns > 0 {
		w.fileSyncNs.Add(uint64(ns))
	}
	if err != nil {
		w.fileSyncErrors.Add(1)
		state.tailZeroed = false
		return err
	}
	w.dsyncFusedCalls.Add(1)
	state.logical += int64(len(frame))
	state.physical = end
	state.syncedPhysical = end
	state.dsyncedPhysical = end
	state.lastLSN = lsn
	return nil
}

// discardUnacceptedFixedSuccessor is only for an exact freshly created
// successor that has never been installed and cannot contain an accepted frame.
// Unix removes and syncs its name. Windows offers only child-based creation
// persistence, so it restores a valid empty successor through the exact handle.
// Both keep a failed reserve from blocking recovery of the accepted predecessor.
func discardUnacceptedFixedSuccessor(parent, file *os.File) error {
	name := filepath.Base(file.Name())
	if err := rootpublication.ValidateStableChildLink(parent, file, name); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return neutralizeUnacceptedFixedSuccessor(file)
	}
	if err := rootpublication.RemoveStableChildFile(parent, name); err != nil {
		return err
	}
	return rootpublication.SyncStableNamespace(parent)
}

// Only discardUnacceptedFixedSuccessor may supply a proven fresh, never-installed
// handle. Empty legacy streams are canonical journal segments. Restoring one is
// a create-only operation, not a claim of Windows rename/removal persistence.
// Any error is retained by the caller's poisoned writer; it cannot permit ACK.
func neutralizeUnacceptedFixedSuccessor(file *os.File) error {
	if err := file.Truncate(0); err != nil {
		return err
	}
	return fixedWALUnacceptedSync(file)
}

// prepareFixedSuccessor never changes the current writer. Capacity and full
// initialization sync must succeed before a successor handle/state is installed.
func (w *Writer) prepareFixedSuccessor(file **os.File, parent *os.File, plan fixedWALSizePlan) (*fixedWAL, int64, walContainerSelection, error) {
	return w.prepareFixedSuccessorAhead(file, parent, plan, nil)
}

func (w *Writer) prepareFixedSuccessorAhead(file **os.File, parent *os.File, plan fixedWALSizePlan, ahead *fixedWALAheadReserve) (*fixedWAL, int64, walContainerSelection, error) {
	return w.prepareFixedSuccessorAheadWithParentSync(file, parent, plan, ahead, true)
}

func (w *Writer) prepareFixedSuccessorAheadWithParentSync(file **os.File, parent *os.File, plan fixedWALSizePlan, ahead *fixedWALAheadReserve, syncParent bool) (*fixedWAL, int64, walContainerSelection, error) {
	state, _, err := loadFixedWAL(*file)
	if err != nil {
		return nil, 0, walContainerSelection{}, err
	}
	selection := existingWALContainer(*file, state, w.productionMediumPolicy, w.preferExt4Stream, w.allowFixedOnAPFS)
	info, err := (*file).Stat()
	if err != nil {
		return nil, 0, selection, err
	}
	if state == nil && info.Size() == 0 {
		if plan.bulkStream {
			selection = bulkStreamWALContainer(*file, w.allowFixedOnAPFS)
		} else {
			selection = selectWALContainer(*file, plan.capacity, w.productionMediumPolicy, w.preferExt4Stream, w.allowFixedOnAPFS)
		}
	}
	needsCapacity := state != nil && state.logical == 0 && !state.fitsEmptyFrame(plan.incoming)
	if (state == nil && selection.fixed) || needsCapacity {
		aheadCapacityOK := ahead != nil && ahead.state != nil &&
			!(ahead.freshFallocated && !w.fixedRelaxedRotation) &&
			(plan.capacity == ahead.state.capacity || (!ahead.freshFallocated && ahead.state.v4 && ahead.state.capacity >= plan.capacity && ahead.state.capacity <= fixedWALDefaultPhysicalBudget))
		if aheadCapacityOK && state == nil && info.Size() == 0 {
			state, err = publishFixedWALReplacementWithParentSync(file, parent, ahead.file, ahead.name, ahead.state, syncParent)
		} else {
			initStart := time.Now()
			state, err = initializeFixedWALWithParentSyncStoreIDAndMode(file, plan.capacity, parent, syncParent, w.storeID, w.fixedRelaxedRotation)
			w.fixedRotation.observeSyncReserve(plan.capacity, time.Since(initStart))
		}
		if err != nil {
			return nil, 0, selection, err
		}
	}
	if state != nil {
		end, sizeErr := fixedWALExtentEnd(state.physical, plan.incoming)
		if plan.incoming > 0 && (sizeErr != nil || end > state.capacity) {
			return nil, 0, selection, ErrRecordTooLarge
		}
		return state, state.logical, selection, nil
	}
	if _, err = (*file).Seek(info.Size(), io.SeekStart); err != nil {
		return nil, 0, selection, err
	}
	return nil, info.Size(), selection, nil
}

func fixedWALCapacityFitsEmptyFrame(capacity, frameBytes int64) bool {
	required, err := fixedWALExtentEnd(fixedWALHeaderSize, frameBytes)
	return err == nil && required <= capacity
}

func (state *fixedWAL) fitsEmptyFrame(frameBytes int64) bool {
	return fixedWALCapacityFitsEmptyFrame(state.capacity, frameBytes)
}

func (state *fixedWAL) recordPendingFrame(frameBytes int64) {
	if state == nil || frameBytes <= 0 {
		return
	}
	if int64(len(state.pending)) != state.pendingLogical+frameBytes {
		state.pendingLogical = 0
		state.pendingPhysical = 0
		return
	}
	end, err := fixedWALExtentEnd(state.physical+state.pendingPhysical, frameBytes)
	if err != nil {
		state.pendingLogical = 0
		state.pendingPhysical = 0
		return
	}
	state.pendingLogical += frameBytes
	state.pendingPhysical = end - state.physical
}

// fixedFitsAppend includes accepted but unflushed logical bytes. Direct V2
// frames buffered in w.fixed.pending carry exact extent accounting so multi-frame
// group-commit waves fill the container rather than rotating early at 25%.
// Any remaining buffered bytes retain the conservative 4x upper bound without
// walking/copying buffered frames.
func (w *Writer) fixedFitsAppend(frameBytes int64) bool {
	if w.fixed == nil {
		return true
	}
	buffered := w.ActiveBytes() - w.fixed.logical
	if buffered < 0 {
		return false
	}
	pendingLogical := w.fixed.pendingLogical
	pendingPhysical := w.fixed.pendingPhysical
	if pendingLogical != int64(len(w.fixed.pending)) || pendingLogical > buffered || pendingPhysical < pendingLogical {
		pendingLogical = 0
		pendingPhysical = 0
	}
	basePhysical := w.fixed.physical + pendingPhysical
	if basePhysical > w.fixed.capacity {
		return false
	}
	end, err := fixedWALExtentEnd(basePhysical, frameBytes)
	if err != nil || end > w.fixed.capacity {
		return false
	}
	unaccounted := buffered - pendingLogical
	return unaccounted <= (w.fixed.capacity-end)/4
}

// fixedFitsWave reports whether appending all frames whose encoded lengths
// (including segmentHeaderSize) are listed in frameSizes fits inside the
// active fixed container without rotating, accounting for exact per-frame
// extent alignment and witness overhead.
func (w *Writer) fixedFitsWave(frameSizes []int64) bool {
	if w.fixed == nil {
		return true
	}
	buffered := w.ActiveBytes() - w.fixed.logical
	if buffered < 0 {
		return false
	}
	pendingLogical := w.fixed.pendingLogical
	pendingPhysical := w.fixed.pendingPhysical
	if pendingLogical != int64(len(w.fixed.pending)) || pendingLogical > buffered || pendingPhysical < pendingLogical {
		pendingLogical = 0
		pendingPhysical = 0
	}
	cur := w.fixed.physical + pendingPhysical
	if cur > w.fixed.capacity {
		return false
	}
	for _, frameBytes := range frameSizes {
		end, err := fixedWALExtentEnd(cur, frameBytes)
		if err != nil || end > w.fixed.capacity {
			return false
		}
		cur = end
	}
	unaccounted := buffered - pendingLogical
	return unaccounted <= (w.fixed.capacity-cur)/4
}

// appendFixedCommandV2Wave validates and encodes a contiguous batch of V2
// frames into w.fixed.pending with a single slice growth and precomputed CRC
// combine. Callers must verify w.cipher == nil, no extension sections, and
// w.fixedFitsWave before reserving LSNs.
func (w *Writer) appendFixedCommandV2Wave(plans []commandFrameV2Encoding) error {
	if len(plans) == 0 {
		return nil
	}
	if w.pendingBatchRecs != 0 {
		if err := w.flushPendingBatch(); err != nil {
			return err
		}
	}
	if err := w.flushBufferedCommandFrames(); err != nil {
		return err
	}
	if err := w.bw.Flush(); err != nil {
		return err
	}
	var totalBytes int
	for i := range plans {
		if plans[i].total > int(^uint(0)>>1)-segmentHeaderSize {
			return ErrRecordTooLarge
		}
		frameSize := segmentHeaderSize + plans[i].total
		if totalBytes > int(^uint(0)>>1)-frameSize {
			return ErrRecordTooLarge
		}
		totalBytes += frameSize
	}
	before := len(w.fixed.pending)
	if before > int(^uint(0)>>1)-totalBytes {
		return ErrRecordTooLarge
	}
	var pending []byte
	if before == 0 && cap(w.fixed.pending) < totalBytes {
		pending = acquireFixedWALPendingBuf(totalBytes)
	}
	if pending == nil {
		pending = slices.Grow(w.fixed.pending, totalBytes)[:before+totalBytes]
	}
	off := before
	for i := range plans {
		plan := &plans[i]
		frameSize := segmentHeaderSize + plan.total
		header := pending[off : off+segmentHeaderSize]
		frame := plan.encodeTo(pending[off+segmentHeaderSize : off+segmentHeaderSize])
		binary.LittleEndian.PutUint32(header[:4], uint32(len(frame)))
		var frameCRC uint32
		if plan.hasPayloadCRC {
			frameCRC = crc32IEEECombine(crc.Checksum(frame[:commandFrameHeaderSize]), plan.payloadCRC, len(plan.env.Payload))
		} else {
			frameCRC = crc.Checksum(frame)
		}
		binary.LittleEndian.PutUint32(header[4:8], frameCRC)
		off += frameSize
	}
	w.cleanEmptySynced = false
	if before == 0 {
		w.fixed.pendingTrustedEnd = 0
		w.fixed.pendingTrustedLastLSN = w.fixed.lastLSN
	}
	off = before
	for i := range plans {
		plan := &plans[i]
		frameSize := segmentHeaderSize + plan.total
		if w.fixed.pendingTrustedEnd == off && plan.env.LSN > w.fixed.pendingTrustedLastLSN {
			w.fixed.pendingTrustedEnd = off + frameSize
			w.fixed.pendingTrustedLastLSN = plan.env.LSN
		}
		if int64(plan.total) > w.fixed.maxIncoming {
			w.fixed.maxIncoming = int64(plan.total)
		}
		off += frameSize
	}
	w.fixed.pending = pending
	// Update pendingLogical/pendingPhysical across all m frames sequentially
	// (recordPendingFrame expects len(pending) to grow one frame at a time).
	if int64(before) == w.fixed.pendingLogical && w.fixed.pendingPhysical >= w.fixed.pendingLogical {
		curPhysical := w.fixed.physical + w.fixed.pendingPhysical
		ok := true
		for i := range plans {
			frameSize := int64(segmentHeaderSize + plans[i].total)
			end, err := fixedWALExtentEnd(curPhysical, frameSize)
			if err != nil {
				ok = false
				break
			}
			curPhysical = end
		}
		if ok {
			w.fixed.pendingLogical += int64(totalBytes)
			w.fixed.pendingPhysical = curPhysical - w.fixed.physical
		} else {
			w.fixed.pendingLogical = 0
			w.fixed.pendingPhysical = 0
		}
	} else {
		w.fixed.pendingLogical = 0
		w.fixed.pendingPhysical = 0
	}
	w.size += int64(totalBytes)
	return nil
}

// StableBytes is a physical immutable extent boundary; Size is logical stream
// length. Stable resource frontiers must never use reserved physical capacity.
func (w *Writer) StableBytes() int64 {
	if w.fixed != nil {
		return w.fixed.physical
	}
	return w.Size()
}

// LogicalFileSize is used by recovery and maintenance, which operate in logical
// stream coordinates. Stable resource tokens continue to use physical bounds.
func LogicalFileSize(file *os.File) (int64, error) {
	state, _, err := loadFixedWAL(file)
	if err != nil {
		return 0, err
	}
	if state != nil {
		return state.logical, nil
	}
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (state *fixedWAL) flush(w *Writer) error {
	// Only the append owner calls flush. Readers and repair load their own
	// immutable extent indexes; the writer needs only the physical/logical cut.
	state.extents = nil
	state.validatedFrames = nil
	if len(state.pending) == 0 {
		state.pendingTrustedEnd = 0
		state.pendingTrustedLastLSN = 0
		return nil
	}
	// Validate every frame before emitting any extent: malformed later bytes
	// must not leave a physically written prefix. Frames emitted exclusively via
	// direct V2 prepared encoders already passed envelope/payload validation, so
	// verify outer checksums, length bounds, and monotone LSNs without repeating
	// full payload decode/comparison walks.
	if state.pendingTrustedEnd == len(state.pending) {
		if err := validateTrustedFixedWALFrames(state.pending); err != nil {
			return err
		}
	} else if _, _, err := validateFixedWALFrames(state.pending); err != nil {
		return err
	}
	base := state.pending
	pending := base
	for len(pending) > 0 {
		size := segmentHeaderSize + int(binary.LittleEndian.Uint32(pending[:4]))
		// Both supported versions store LSN at bytes 20:28 of their common
		// header. The full pass above proved these bounds and this exact identity;
		// append exclusion keeps pending unchanged throughout both passes.
		lsn := binary.LittleEndian.Uint64(pending[segmentHeaderSize+20 : segmentHeaderSize+28])
		if err := state.flushExtent(w, pending[:size], lsn); err != nil {
			state.pending = pending
			state.pendingLogical = 0
			state.pendingPhysical = 0
			state.pendingTrustedEnd = 0
			state.pendingTrustedLastLSN = 0
			return err
		}
		pending = pending[size:]
	}
	state.pending = base[:0]
	state.pendingLogical = 0
	state.pendingPhysical = 0
	state.pendingTrustedEnd = 0
	state.pendingTrustedLastLSN = 0
	return nil
}

// TruncateLogicalFile is exclusive startup repair, before writer construction.
// For a fixed container it atomically publishes a fully synced replacement with
// the original header/retained complete extents and initialized zero reserve.
// It transfers the caller's owned handle to the canonical replacement; other
// retained handles keep the unchanged original inode. It cannot update a live
// Writer's buffered state, resource tokens, or logical/physical frontiers.
// On error callers must abort/close, including after ambiguous namespace sync.
// Stream files retain their original in-place truncation behavior.
func TruncateLogicalFile(file **os.File, offset int64) error {
	if file == nil || *file == nil {
		return os.ErrInvalid
	}
	previous := *file
	state, _, err := loadFixedWAL(previous)
	if err != nil {
		return err
	}
	if state == nil {
		return previous.Truncate(offset)
	}
	physical := int64(fixedWALHeaderSize)
	logical := int64(0)
	for _, extent := range state.extents {
		if logical == offset {
			break
		}
		if state.incomplete[extent.logical] != nil {
			return fmt.Errorf("%w: logical repair retains an incomplete frame", ErrCorrupt)
		}
		logical += extent.length
		physical = extent.end
		if logical > offset {
			return fmt.Errorf("%w: logical repair is inside a frame", ErrCorrupt)
		}
	}
	if logical != offset {
		return ErrCorrupt
	}
	if offset == state.logical && !state.dirtyRelaxedTail {
		return nil // The validated reserve is already empty.
	}
	if !FixedWALCreationSupported() {
		return rootpublication.ErrNamespacePersistenceUnsupported
	}
	parent, err := rootpublication.OpenStableParent(filepath.Dir(previous.Name()))
	if err != nil {
		return err
	}
	defer parent.Close()
	name := filepath.Base(previous.Name())
	if err = rootpublication.ValidateStableChildLink(parent, previous, name); err != nil {
		return err
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	privateName := fmt.Sprintf(".wal-repair-%x", nonce)
	private, err := rootpublication.OpenStableChildFile(parent, privateName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		_ = private.Close()
		removePrivateFixedWAL(parent, privateName)
	}()
	if err = durabilitycut.EmitStableNamespace(durabilitycut.NamespaceCreate, durabilitycut.ResourceCommandWAL, parent.Name(), "", private.Name(), parent, private, "", privateName); err != nil {
		return err
	}
	block := make([]byte, 64<<10)
	for off := int64(0); off < state.capacity; {
		size := min(int64(len(block)), state.capacity-off)
		clear(block[:size])
		if retained := min(size, physical-off); retained > 0 {
			if _, err = previous.ReadAt(block[:retained], off); err != nil {
				return err
			}
		}
		if err = fixedWALRepairWrite(private, block[:size], off); err != nil {
			return err
		}
		off += size
	}
	if err = durabilitycut.EmitStablePath(durabilitycut.BeforeDependencyFileSync, durabilitycut.ResourceCommandWAL, parent.Name(), private.Name(), private); err != nil {
		return err
	}
	if err = fixedWALRepairSync(private); err != nil {
		return err
	}
	if err = durabilitycut.EmitStablePath(durabilitycut.AfterDependencyFileSync, durabilitycut.ResourceCommandWAL, parent.Name(), private.Name(), private); err != nil {
		return err
	}
	initializedInfo, err := private.Stat()
	if err != nil {
		return err
	}
	if err = rootpublication.ValidateStableChildLink(parent, previous, name); err != nil {
		return err
	}
	// Full private sync precedes atomic publication. Even if the namespace
	// barrier fails, the canonical name can expose only the original retryable
	// image or the complete repair. Keep old custody until a new handle exists.
	publishErr := publishInitializedFixedWAL(parent, privateName, name)
	replacement, openErr := fixedWALRepairOpen(parent, name, os.O_RDWR, 0)
	if openErr != nil {
		return errors.Join(publishErr, openErr)
	}
	*file = replacement
	closeErr := previous.Close()
	if publishErr != nil || closeErr != nil {
		return errors.Join(publishErr, closeErr)
	}
	replacementInfo, err := replacement.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(initializedInfo, replacementInfo) {
		return fmt.Errorf("%w: fixed WAL repair changed initialized identity", rootpublication.ErrResourceConflict)
	}
	return nil
}

func syncCommandWALFile(file *os.File) error {
	var magic [8]byte
	if _, err := file.ReadAt(magic[:], 0); err != nil && err != io.EOF {
		return err
	}
	if magic == fixedWALMagic || magic == fixedWALMagicV4 {
		return syncWALData(file)
	}
	return stableio.SyncFile(file)
}

// fixedWALStream presents validated logical bytes from exact immutable extents
// without materializing or copying the complete log on every reader open.
type fixedWALStream struct {
	file           *os.File
	state          *fixedWAL
	offset         int64
	index          int
	input          *io.SectionReader
	buffer         *bufio.Reader
	physicalOffset int64
}

func (stream *fixedWALStream) Read(p []byte) (int, error) {
	if stream.offset >= stream.state.logical {
		return 0, io.EOF
	}
	n := 0
	for len(p) > 0 && stream.offset < stream.state.logical {
		index := stream.index
		if index >= len(stream.state.extents) || stream.offset < stream.state.extents[index].logical || stream.offset >= stream.state.extents[index].logical+stream.state.extents[index].length {
			// Sequential reads advance in constant time. Random seeks retain
			// the existing validated extent index and logarithmic lookup.
			if index+1 < len(stream.state.extents) && stream.offset == stream.state.extents[index+1].logical {
				index++
			} else {
				index = sort.Search(len(stream.state.extents), func(i int) bool { e := stream.state.extents[i]; return e.logical+e.length > stream.offset })
			}
			stream.index = index
		}
		extent := stream.state.extents[index]
		inside := stream.offset - extent.logical
		size := min(int64(len(p)), extent.length-inside)
		physical := extent.physical + fixedWALWitnessSize + inside
		if stream.buffer == nil {
			stream.input = io.NewSectionReader(stream.file, 0, stream.state.physical)
			stream.buffer = bufio.NewReaderSize(stream.input, fixedWALReadBufferSize)
		}
		if physical != stream.physicalOffset {
			skip := physical - stream.physicalOffset
			if skip >= 0 && skip <= int64(stream.buffer.Buffered()) {
				_, _ = stream.buffer.Discard(int(skip))
			} else {
				if _, err := stream.input.Seek(physical, io.SeekStart); err != nil {
					return n, err
				}
				stream.buffer.Reset(stream.input)
			}
			stream.physicalOffset = physical
		}
		count, err := readFixedWALFull(stream.buffer, p[:size])
		stream.physicalOffset += int64(count)
		n += count
		stream.offset += int64(count)
		p = p[count:]
		if err != nil {
			return n, err
		}
	}
	return n, nil
}
func (stream *fixedWALStream) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += stream.offset
	case io.SeekEnd:
		offset += stream.state.logical
	default:
		return 0, os.ErrInvalid
	}
	if offset < 0 {
		return 0, os.ErrInvalid
	}
	stream.offset = offset
	return offset, nil
}

// CommandWALIncompleteFrame retains only independently validated V2 identity
// from a bounded interrupted relaxed or durable extent. It is not a valid
// replay frame or durability authority. Readers continue so later positive
// barriers are seen.
type CommandWALIncompleteFrame struct {
	Envelope  CommandEnvelope
	EndOffset int64
}

func (*CommandWALIncompleteFrame) Error() string { return ErrCommandWALTerminalTail.Error() }
func (*CommandWALIncompleteFrame) Unwrap() error { return ErrCommandWALTerminalTail }

// InspectLogicalTailPhysicalRange validates the terminal tail starting at
// logicalOffset and returns its exact physical byte range [physicalStart,
// physicalEnd) without allocating or reading the tail bytes. For stream WALs
// it returns [logicalOffset, fileSize). For fixed WAL containers it verifies
// that the extent beginning at logicalOffset is the terminal extent, is marked
// incomplete, and no earlier extent is incomplete; for TDBWAL4 it returns
// [extent.physical, capacity) (the full physical tail replaced by
// TruncateLogicalFile).
func InspectLogicalTailPhysicalRange(path string, logicalOffset int64) (physicalStart int64, physicalEnd int64, isFixed bool, err error) {
	if logicalOffset < 0 {
		return 0, 0, false, os.ErrInvalid
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, false, err
	}
	defer f.Close()
	state, _, err := loadFixedWAL(f)
	if err != nil {
		return 0, 0, false, err
	}
	if state == nil {
		info, statErr := f.Stat()
		if statErr != nil {
			return 0, 0, false, statErr
		}
		if logicalOffset >= info.Size() {
			return 0, 0, false, fmt.Errorf("%w: logical offset %d beyond stream size %d", ErrCorrupt, logicalOffset, info.Size())
		}
		return logicalOffset, info.Size(), false, nil
	}
	defer state.releaseReaderSlices()
	if len(state.extents) == 0 {
		return 0, 0, true, fmt.Errorf("%w: fixed WAL has no extents", ErrCorrupt)
	}
	lastIdx := len(state.extents) - 1
	for i := 0; i < lastIdx; i++ {
		if state.incomplete[state.extents[i].logical] != nil {
			return 0, 0, true, fmt.Errorf("%w: fixed WAL has non-terminal incomplete extent at logical=%d", ErrCorrupt, state.extents[i].logical)
		}
	}
	if state.dirtyRelaxedTail {
		return 0, 0, true, fmt.Errorf("%w: fixed WAL has dirty relaxed tail", ErrCorrupt)
	}
	last := state.extents[lastIdx]
	if last.logical != logicalOffset || state.incomplete[last.logical] == nil {
		return 0, 0, true, fmt.Errorf("%w: fixed WAL terminal extent logical=%d does not match requested offset=%d", ErrCorrupt, last.logical, logicalOffset)
	}
	end := last.end
	if state.v4 {
		// Verify no valid current-identity witness exists in [last.end, capacity)
		// before approving a TDBWAL4 tail replacement that zeroes through capacity.
		if err := ensureNoCurrentIdentityWitnessBeyond(f, state.identity, last.end, state.capacity); err != nil {
			return 0, 0, true, err
		}
		// TruncateLogicalFile atomically replaces the container with a fresh
		// image zeroing [last.physical, state.capacity), so for TDBWAL4 report
		// the full physical tail replaced by apply (including any stale
		// prior-identity reserve bytes beyond last.end).
		end = state.capacity
	}
	if end <= last.physical || end > state.capacity {
		return 0, 0, true, ErrCorrupt
	}
	return last.physical, end, true, nil
}

// ValidateNoCurrentIdentityWitnessBeyondLogicalEnd verifies that a TDBWAL4
// segment (including one that appears logically empty) contains no valid
// current-identity extent or footer witness beyond its parsed physical end.
// Non-TDBWAL4 segments return nil.
func ValidateNoCurrentIdentityWitnessBeyondLogicalEnd(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	state, _, err := loadFixedWAL(f)
	if err != nil {
		return err
	}
	if state == nil {
		return nil
	}
	defer state.releaseReaderSlices()
	if !state.v4 {
		return nil
	}
	return ensureNoCurrentIdentityWitnessBeyond(f, state.identity, state.physical, state.capacity)
}

// ensureNoCurrentIdentityWitnessBeyond scans [start, capacity) at 32-byte
// alignment (covering 64-byte fixedWALAlignment) for any valid current-identity
// extent header or footer witness in a TDBWAL4 container.
func ensureNoCurrentIdentityWitnessBeyond(f *os.File, identity [16]byte, start, capacity int64) error {
	const step = int64(32)
	scanStart := (start + step - 1) &^ (step - 1)
	if scanStart+fixedWALWitnessSize > capacity {
		return nil
	}
	const chunkSize = int64(64 << 10)
	buf := make([]byte, chunkSize+fixedWALWitnessSize)
	for base := scanStart; base+fixedWALWitnessSize <= capacity; base += chunkSize {
		readLen := min(chunkSize+fixedWALWitnessSize, capacity-base)
		if _, err := io.ReadFull(io.NewSectionReader(f, base, readLen), buf[:readLen]); err != nil {
			return err
		}
		limit := min(chunkSize, readLen-fixedWALWitnessSize+1)
		for rel := int64(0); rel < limit; rel += step {
			w := buf[rel : rel+fixedWALWitnessSize]
			off := base + rel
			if validFixedWALWitness(w, fixedWALExtentMagic, identity, off) {
				return fmt.Errorf("%w: TDBWAL4 contains current-identity extent witness beyond terminal tail at %d", ErrCorrupt, off)
			}
			if bytes.Equal(w[:8], fixedWALEndMagic[:]) && bytes.Equal(w[8:24], identity[:]) && validFixedWALWitnessBodyCRC(w) {
				return fmt.Errorf("%w: TDBWAL4 contains current-identity footer witness beyond terminal tail at %d", ErrCorrupt, off)
			}
		}
	}
	return nil
}

// InspectLogicalTailRawBytes reads the exact physical raw bytes that would be
// removed if path were truncated to logicalOffset.
func InspectLogicalTailRawBytes(path string, logicalOffset int64) (raw []byte, physicalStart int64, physicalEnd int64, isFixed bool, err error) {
	physicalStart, physicalEnd, isFixed, err = InspectLogicalTailPhysicalRange(path, logicalOffset)
	if err != nil {
		return nil, 0, 0, isFixed, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, 0, isFixed, err
	}
	defer f.Close()
	length := physicalEnd - physicalStart
	buf := make([]byte, length)
	if _, readErr := io.ReadFull(io.NewSectionReader(f, physicalStart, length), buf); readErr != nil {
		return nil, 0, 0, isFixed, readErr
	}
	return buf, physicalStart, physicalEnd, isFixed, nil
}
