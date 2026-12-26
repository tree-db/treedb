package db

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

const (
	leafGenerationRecordLengthIndexChunkBytes    = 256 << 10
	leafGenerationRecordLengthIndexMagic         = "TLGI"
	leafGenerationRecordLengthIndexVersionV1     = 1
	leafGenerationRecordLengthIndexVersion       = 2
	leafGenerationRecordLengthIndexHeaderSizeV2  = 48
	leafGenerationRecordLengthIndexTrailerSizeV2 = 4
	leafGenerationRecordLengthIndexSuffix        = ".lenidx"

	leafGenerationFrameHeaderHopBytes = valuelog.HeaderSize + valuelog.FrameHeaderSize
	leafGenerationRecordFlagGrouped   = byte(1 << 0)

	tlgiV2Len24Mask     uint32 = 0x00FFFFFF
	tlgiV2Len24Overflow uint32 = 0x00FFFFFF
	tlgiV2K8Shift       uint32 = 24
)

const (
	tlgiV2FlagHasFastBlockCodec uint32 = 1 << iota
	tlgiV2FlagFastBlockCodecKnown
	tlgiV2FlagAuthoritativeContiguous
	tlgiV2FlagFileIdentityKnown

	tlgiV2KnownFlagsMask = tlgiV2FlagHasFastBlockCodec |
		tlgiV2FlagFastBlockCodecKnown |
		tlgiV2FlagAuthoritativeContiguous |
		tlgiV2FlagFileIdentityKnown
)

type leafGenerationRecordLengthIndex struct {
	offsets              []uint32
	lengths              []uint32
	k8s                  []uint8
	highOffsets          []uint32
	unknownCodecOffsets  map[uint64]struct{}
	unknownKOffsets      map[uint64]struct{}
	hasFastBlockCodec    bool
	codecObserved        bool
	hasUnknownCodecFrame bool
	sealedFileBytes      uint64
	verifiedFileBytes    uint64
	fileIdentityHash     uint64
	firstRecordCRC       uint32
	lastRecordCRC        uint32
	sharedSlices         atomic.Bool
	firstRecordCRCKnown  bool
	lastRecordCRCKnown   bool
	fileIdentityKnown    bool
}

var leafGenerationRecordLengthIndexScanHook struct {
	mu sync.Mutex
	fn func(rawFileID uint32)
}

var leafGenerationFrameIndexScanHook struct {
	mu sync.Mutex
	fn func(rawFileID uint32)
}

func e2RegisterLeafGenerationFrameIndexScanHook(hook func(rawFileID uint32)) func() {
	leafGenerationFrameIndexScanHook.mu.Lock()
	prev := leafGenerationFrameIndexScanHook.fn
	leafGenerationFrameIndexScanHook.fn = hook
	leafGenerationFrameIndexScanHook.mu.Unlock()
	return func() {
		leafGenerationFrameIndexScanHook.mu.Lock()
		leafGenerationFrameIndexScanHook.fn = prev
		leafGenerationFrameIndexScanHook.mu.Unlock()
	}
}

func runLeafGenerationFrameIndexScanHook(rawFileID uint32) {
	leafGenerationFrameIndexScanHook.mu.Lock()
	hook := leafGenerationFrameIndexScanHook.fn
	leafGenerationFrameIndexScanHook.mu.Unlock()
	if hook != nil {
		hook(rawFileID)
	}
}

func registerLeafGenerationRecordLengthIndexScanHook(hook func(rawFileID uint32)) func() {
	leafGenerationRecordLengthIndexScanHook.mu.Lock()
	prev := leafGenerationRecordLengthIndexScanHook.fn
	leafGenerationRecordLengthIndexScanHook.fn = hook
	leafGenerationRecordLengthIndexScanHook.mu.Unlock()
	return func() {
		leafGenerationRecordLengthIndexScanHook.mu.Lock()
		leafGenerationRecordLengthIndexScanHook.fn = prev
		leafGenerationRecordLengthIndexScanHook.mu.Unlock()
	}
}

func runLeafGenerationRecordLengthIndexScanHook(rawFileID uint32) {
	leafGenerationRecordLengthIndexScanHook.mu.Lock()
	hook := leafGenerationRecordLengthIndexScanHook.fn
	leafGenerationRecordLengthIndexScanHook.mu.Unlock()
	if hook != nil {
		hook(rawFileID)
	}
}

func (idx *leafGenerationRecordLengthIndex) clone() *leafGenerationRecordLengthIndex {
	if idx == nil {
		return nil
	}
	cp := &leafGenerationRecordLengthIndex{
		hasFastBlockCodec:    idx.hasFastBlockCodec,
		codecObserved:        idx.codecObserved,
		hasUnknownCodecFrame: idx.hasUnknownCodecFrame,
		sealedFileBytes:      idx.sealedFileBytes,
		verifiedFileBytes:    idx.verifiedFileBytes,
		fileIdentityHash:     idx.fileIdentityHash,
		firstRecordCRC:       idx.firstRecordCRC,
		lastRecordCRC:        idx.lastRecordCRC,
		firstRecordCRCKnown:  idx.firstRecordCRCKnown,
		lastRecordCRCKnown:   idx.lastRecordCRCKnown,
		fileIdentityKnown:    idx.fileIdentityKnown,
	}
	anyShared := false
	if n := len(idx.offsets); n > 0 {
		cp.offsets = idx.offsets[:n:n]
		anyShared = true
	}
	if n := len(idx.lengths); n > 0 {
		cp.lengths = idx.lengths[:n:n]
		anyShared = true
	}
	if n := len(idx.k8s); n > 0 {
		cp.k8s = idx.k8s[:n:n]
		anyShared = true
	}
	if n := len(idx.highOffsets); n > 0 {
		cp.highOffsets = idx.highOffsets[:n:n]
		anyShared = true
	}
	if anyShared {
		if !idx.sharedSlices.Load() {
			idx.sharedSlices.Store(true)
		}
		cp.sharedSlices.Store(true)
	}
	if len(idx.unknownCodecOffsets) > 0 {
		cp.unknownCodecOffsets = make(map[uint64]struct{}, len(idx.unknownCodecOffsets))
		for k := range idx.unknownCodecOffsets {
			cp.unknownCodecOffsets[k] = struct{}{}
		}
	}
	if len(idx.unknownKOffsets) > 0 {
		cp.unknownKOffsets = make(map[uint64]struct{}, len(idx.unknownKOffsets))
		for k := range idx.unknownKOffsets {
			cp.unknownKOffsets[k] = struct{}{}
		}
	}
	return cp
}

func (idx *leafGenerationRecordLengthIndex) unshareSlicesForWrite() {
	if idx == nil || !idx.sharedSlices.Load() {
		return
	}
	if n := len(idx.offsets); n > 0 {
		cp := make([]uint32, n)
		copy(cp, idx.offsets)
		idx.offsets = cp
	} else {
		idx.offsets = nil
	}
	if n := len(idx.lengths); n > 0 {
		cp := make([]uint32, n)
		copy(cp, idx.lengths)
		idx.lengths = cp
	} else {
		idx.lengths = nil
	}
	if n := len(idx.k8s); n > 0 {
		cp := make([]uint8, n)
		copy(cp, idx.k8s)
		idx.k8s = cp
	} else {
		idx.k8s = nil
	}
	if n := len(idx.highOffsets); n > 0 {
		cp := make([]uint32, n)
		copy(cp, idx.highOffsets)
		idx.highOffsets = cp
	} else {
		idx.highOffsets = nil
	}
	idx.sharedSlices.Store(false)
}

func (idx *leafGenerationRecordLengthIndex) allKKnown() bool {
	return idx != nil && len(idx.unknownKOffsets) == 0
}

func (idx *leafGenerationRecordLengthIndex) allCodecKnown() bool {
	if idx == nil {
		return false
	}
	if idx.hasFastBlockCodec {
		return true
	}
	return idx.codecObserved && !idx.hasUnknownCodecFrame && len(idx.unknownCodecOffsets) == 0
}

func (idx *leafGenerationRecordLengthIndex) k8At(i int) uint8 {
	if idx == nil || i < 0 || i >= len(idx.k8s) {
		return 0
	}
	return idx.k8s[i]
}

func (idx *leafGenerationRecordLengthIndex) highOffsetAt(i int) uint32 {
	if idx == nil || i < 0 || i >= len(idx.highOffsets) {
		return 0
	}
	return idx.highOffsets[i]
}

func (idx *leafGenerationRecordLengthIndex) fullOffsetAt(i int) uint64 {
	return (uint64(idx.highOffsetAt(i)) << 32) | uint64(idx.offsets[i])
}

func (idx *leafGenerationRecordLengthIndex) ensureK8Slice() {
	if idx == nil {
		return
	}
	idx.unshareSlicesForWrite()
	if len(idx.k8s) < len(idx.offsets) {
		grown := make([]uint8, len(idx.offsets))
		copy(grown, idx.k8s)
		idx.k8s = grown
	}
}

func (idx *leafGenerationRecordLengthIndex) ensureHighOffsetsSlice() {
	if idx == nil {
		return
	}
	idx.unshareSlicesForWrite()
	if len(idx.highOffsets) < len(idx.offsets) {
		grown := make([]uint32, len(idx.offsets))
		copy(grown, idx.highOffsets)
		idx.highOffsets = grown
	}
}

func (idx *leafGenerationRecordLengthIndex) add(offset uint64, length uint32) bool {
	return idx.addFrame(offset, length, 0, false, false, false)
}

func (idx *leafGenerationRecordLengthIndex) addFrame(offset uint64, length uint32, k8 uint8, fastBlockCodec bool, codecKnown bool, kKnown bool) bool {
	if idx == nil || length == 0 {
		return false
	}
	if len(idx.lengths) != len(idx.offsets) {
		return false
	}
	if codecKnown {
		idx.codecObserved = true
		if fastBlockCodec {
			idx.hasFastBlockCodec = true
		}
	}
	storedK8 := k8
	if !kKnown {
		storedK8 = 0
	}
	off32 := uint32(offset)
	high32 := uint32(offset >> 32)
	n := len(idx.offsets)
	if n == 0 || idx.fullOffsetAt(n-1) < offset {
		idx.unshareSlicesForWrite()
		if len(idx.k8s) > 0 || storedK8 != 0 {
			idx.ensureK8Slice()
			idx.k8s = append(idx.k8s, storedK8)
		}
		if len(idx.highOffsets) > 0 || high32 != 0 {
			idx.ensureHighOffsetsSlice()
			idx.highOffsets = append(idx.highOffsets, high32)
		}
		idx.offsets = append(idx.offsets, off32)
		idx.lengths = append(idx.lengths, length)
		if !codecKnown {
			if idx.unknownCodecOffsets == nil {
				idx.unknownCodecOffsets = make(map[uint64]struct{}, 4)
			}
			idx.unknownCodecOffsets[offset] = struct{}{}
			idx.hasUnknownCodecFrame = true
		}
		if !kKnown {
			if idx.unknownKOffsets == nil {
				idx.unknownKOffsets = make(map[uint64]struct{}, 4)
			}
			idx.unknownKOffsets[offset] = struct{}{}
		}
		idx.sealedFileBytes = 0
		idx.verifiedFileBytes = 0
		idx.lastRecordCRCKnown = false
		return true
	}

	i := sort.Search(n, func(i int) bool {
		return idx.fullOffsetAt(i) >= offset
	})
	if i < n && idx.fullOffsetAt(i) == offset {
		curK8 := idx.k8At(i)
		_, curWasUnknownK := idx.unknownKOffsets[offset]
		upgraded := false
		if codecKnown && len(idx.unknownCodecOffsets) > 0 {
			if _, wasUnknown := idx.unknownCodecOffsets[offset]; wasUnknown {
				delete(idx.unknownCodecOffsets, offset)
				idx.hasUnknownCodecFrame = len(idx.unknownCodecOffsets) > 0
				upgraded = true
			}
		} else if codecKnown && idx.hasUnknownCodecFrame && len(idx.unknownCodecOffsets) == 0 {
			idx.hasUnknownCodecFrame = false
			upgraded = true
		}
		if kKnown && curWasUnknownK {
			delete(idx.unknownKOffsets, offset)
			upgraded = true
		}

		nextK8 := k8
		if !kKnown {
			nextK8 = curK8
		} else if !codecKnown && nextK8 == 0 && curK8 != 0 && !curWasUnknownK {
			nextK8 = curK8
		}
		if idx.lengths[i] == length && curK8 == nextK8 {
			return upgraded
		}
		idx.unshareSlicesForWrite()
		idx.lengths[i] = length
		if len(idx.k8s) > 0 || nextK8 != 0 {
			idx.ensureK8Slice()
			idx.k8s[i] = nextK8
		}
		idx.sealedFileBytes = 0
		idx.verifiedFileBytes = 0
		idx.lastRecordCRCKnown = false
		return true
	}

	idx.unshareSlicesForWrite()
	if len(idx.k8s) > 0 || storedK8 != 0 {
		idx.ensureK8Slice()
		idx.k8s = append(idx.k8s, 0)
		copy(idx.k8s[i+1:], idx.k8s[i:])
		idx.k8s[i] = storedK8
	}
	if len(idx.highOffsets) > 0 || high32 != 0 {
		idx.ensureHighOffsetsSlice()
		idx.highOffsets = append(idx.highOffsets, 0)
		copy(idx.highOffsets[i+1:], idx.highOffsets[i:])
		idx.highOffsets[i] = high32
	}
	idx.offsets = append(idx.offsets, 0)
	copy(idx.offsets[i+1:], idx.offsets[i:])
	idx.offsets[i] = off32
	idx.lengths = append(idx.lengths, 0)
	copy(idx.lengths[i+1:], idx.lengths[i:])
	idx.lengths[i] = length
	if !codecKnown {
		if idx.unknownCodecOffsets == nil {
			idx.unknownCodecOffsets = make(map[uint64]struct{}, 4)
		}
		idx.unknownCodecOffsets[offset] = struct{}{}
		idx.hasUnknownCodecFrame = true
	}
	if !kKnown {
		if idx.unknownKOffsets == nil {
			idx.unknownKOffsets = make(map[uint64]struct{}, 4)
		}
		idx.unknownKOffsets[offset] = struct{}{}
	}
	idx.sealedFileBytes = 0
	idx.verifiedFileBytes = 0
	if i == 0 {
		idx.firstRecordCRCKnown = false
	}
	if i == n {
		idx.lastRecordCRCKnown = false
	}
	return true
}

func (idx *leafGenerationRecordLengthIndex) isContiguousTo(sealedBytes uint64) bool {
	if idx == nil || len(idx.offsets) != len(idx.lengths) {
		return false
	}
	n := len(idx.offsets)
	if n == 0 {
		return sealedBytes == 0
	}
	if sealedBytes < uint64(valuelog.HeaderSize) {
		return false
	}
	expectOff := uint64(4)
	for i := 0; i < n; i++ {
		expLen := idx.lengths[i]
		if expLen < uint32(valuelog.HeaderSize-4) || expLen >= tlgiV2Len24Overflow {
			return false
		}
		if idx.k8At(i) > 0 && expLen < uint32(valuelog.HeaderSize-4+valuelog.FrameHeaderSize) {
			return false
		}
		if idx.fullOffsetAt(i) != expectOff {
			return false
		}
		end := expectOff + uint64(expLen)
		if i+1 < n {
			if end+4 > sealedBytes {
				return false
			}
			expectOff = end + 4
		} else {
			return end == sealedBytes
		}
	}
	return false
}

func (idx *leafGenerationRecordLengthIndex) toLeafFrameIndex(sealed bool) *valuelog.LeafFrameIndex {
	if idx == nil {
		return nil
	}
	n := len(idx.offsets)
	if len(idx.lengths) != n {
		return nil
	}
	out := valuelog.NewLeafFrameIndexWithCapacity(n)
	allCodecKnown := idx.allCodecKnown()
	for i := 0; i < n; i++ {
		off := idx.fullOffsetAt(i)
		expLen := idx.lengths[i]
		_, unknownK := idx.unknownKOffsets[off]
		if unknownK {
			out.NoteAppendedLeafUnknownKHint(off, expLen)
			continue
		}
		_, unknownCodec := idx.unknownCodecOffsets[off]
		k8 := idx.k8At(i)
		if allCodecKnown || (idx.codecObserved && !unknownCodec) {
			out.NoteAppendedLeafFrame(off, expLen, k8, idx.hasFastBlockCodec && i == 0)
		} else {
			out.NoteAppendedLeafLengthHint(off, expLen, k8)
		}
	}
	if allCodecKnown {
		out.SetHasFastBlockCodec(idx.hasFastBlockCodec)
	}
	if idx.verifiedFileBytes > 0 {
		out.SetVerifiedFileBytes(idx.verifiedFileBytes)
	} else if idx.sealedFileBytes > 0 {
		out.SetVerifiedFileBytes(idx.sealedFileBytes)
	}
	if sealed {
		return out.Seal()
	}
	return out
}

func leafGenerationRecordLengthIndexFromFrameIndex(fidx *valuelog.LeafFrameIndex) *leafGenerationRecordLengthIndex {
	if fidx == nil {
		return nil
	}
	n := fidx.Len()
	out := &leafGenerationRecordLengthIndex{
		offsets:              make([]uint32, 0, n),
		lengths:              make([]uint32, 0, n),
		k8s:                  make([]uint8, 0, n),
		hasFastBlockCodec:    fidx.HasFastBlockCodec(),
		codecObserved:        fidx.FastBlockCodecKnown(),
		hasUnknownCodecFrame: !fidx.FastBlockCodecKnown(),
	}
	for i := 0; i < n; i++ {
		off, expLen, k8, ok := fidx.Entry(i)
		if !ok {
			continue
		}
		if off > uint64(^uint32(0)) || len(out.highOffsets) > 0 {
			if len(out.highOffsets) < len(out.offsets) {
				out.highOffsets = make([]uint32, len(out.offsets), n)
			}
			out.highOffsets = append(out.highOffsets, uint32(off>>32))
		}
		out.offsets = append(out.offsets, uint32(off))
		out.lengths = append(out.lengths, expLen)
		out.k8s = append(out.k8s, k8)
	}
	return out
}

func leafGenerationRecordLengthIndexPath(rootDir string, rawFileID uint32) string {
	if rootDir == "" || rawFileID == 0 {
		return ""
	}
	return leafGenerationFallbackPath(rootDir, rawFileID) + leafGenerationRecordLengthIndexSuffix
}

func leafGenerationFileIdentityHash(file *os.File) (uint64, bool) {
	if file == nil {
		return 0, false
	}
	id, err := rootpublication.StableIdentityFromFile(file)
	if err != nil || id.Platform == "" || id.ObjectID == ([16]byte{}) {
		return 0, false
	}
	var buf [68]byte
	n := copy(buf[:32], id.Platform)
	buf[n] = 0
	n++
	binary.LittleEndian.PutUint64(buf[n:n+8], id.VolumeID)
	n += 8
	copy(buf[n:n+16], id.ObjectID[:])
	n += 16
	lo := crc.Checksum(buf[:n])
	binary.LittleEndian.PutUint32(buf[n:n+4], ^lo)
	hi := crc.Checksum(buf[:n+4])
	return (uint64(hi) << 32) | uint64(lo), true
}

func saveLeafGenerationRecordLengthIndexFile(path string, rawFileID uint32, idx *leafGenerationRecordLengthIndex) error {
	if path == "" || rawFileID == 0 {
		return nil
	}
	count := 0
	if idx != nil {
		count = len(idx.offsets)
		if len(idx.lengths) != count {
			return fmt.Errorf("leaf generation record-length index: encode %q: offset/length mismatch", path)
		}
	}
	if count == 0 {
		// A fresh empty hint has no records to advertise. Replace existing
		// entries as usual so an older nonempty table cannot survive.
		if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
			// ENOENT can also mean the directory disappeared. In that case
			// let the normal atomic write report the storage error.
			if parent, err := os.Stat(filepath.Dir(path)); err == nil && parent.IsDir() {
				return nil
			}
		}
	}

	var (
		sealedBytes      uint64
		firstCRC         uint32
		lastCRC          uint32
		fileIdentityHash uint64
		flags            uint32
	)
	if count == 0 {
		flags = tlgiV2FlagFastBlockCodecKnown | tlgiV2FlagAuthoritativeContiguous
		if idx != nil && idx.fileIdentityKnown {
			fileIdentityHash = idx.fileIdentityHash
			flags |= tlgiV2FlagFileIdentityKnown
		}
	} else if idx != nil {
		sealedBytes = idx.sealedFileBytes
		firstCRC = idx.firstRecordCRC
		lastCRC = idx.lastRecordCRC
		if idx.fileIdentityKnown {
			fileIdentityHash = idx.fileIdentityHash
			flags |= tlgiV2FlagFileIdentityKnown
		}
		if idx.hasFastBlockCodec {
			flags |= tlgiV2FlagHasFastBlockCodec | tlgiV2FlagFastBlockCodecKnown
		} else if idx.allCodecKnown() {
			flags |= tlgiV2FlagFastBlockCodecKnown
		}
		if idx.allKKnown() &&
			idx.firstRecordCRCKnown &&
			idx.lastRecordCRCKnown &&
			idx.fileIdentityKnown &&
			sealedBytes > 0 &&
			idx.isContiguousTo(sealedBytes) {
			flags |= tlgiV2FlagAuthoritativeContiguous
		}
	}

	totalBytes := leafGenerationRecordLengthIndexHeaderSizeV2 + count*8 + leafGenerationRecordLengthIndexTrailerSizeV2
	out := make([]byte, totalBytes)
	copy(out[0:4], leafGenerationRecordLengthIndexMagic)
	binary.LittleEndian.PutUint32(out[4:8], leafGenerationRecordLengthIndexVersion)
	binary.LittleEndian.PutUint32(out[8:12], rawFileID)
	binary.LittleEndian.PutUint32(out[12:16], uint32(count))
	binary.LittleEndian.PutUint64(out[16:24], sealedBytes)
	binary.LittleEndian.PutUint32(out[24:28], firstCRC)
	binary.LittleEndian.PutUint32(out[28:32], lastCRC)
	binary.LittleEndian.PutUint64(out[32:40], fileIdentityHash)
	binary.LittleEndian.PutUint32(out[40:44], flags)
	binary.LittleEndian.PutUint32(out[44:48], 0)

	if idx != nil {
		for i := 0; i < count; i++ {
			expLen := idx.lengths[i]
			if expLen == 0 {
				return fmt.Errorf("leaf generation record-length index: encode %q: zero length at entry %d", path, i)
			}
			len24 := expLen
			if len24 >= tlgiV2Len24Overflow {
				len24 = tlgiV2Len24Overflow
			}
			k8 := idx.k8At(i)
			base := leafGenerationRecordLengthIndexHeaderSizeV2 + i*8
			binary.LittleEndian.PutUint32(out[base:base+4], idx.offsets[i])
			binary.LittleEndian.PutUint32(out[base+4:base+8], (uint32(k8)<<tlgiV2K8Shift)|len24)
		}
	}

	checksumOff := totalBytes - leafGenerationRecordLengthIndexTrailerSizeV2
	binary.LittleEndian.PutUint32(out[checksumOff:], crc.Checksum(out[:checksumOff]))

	// .lenidx is a strictly advisory rebuildable cache: if lost, v1, or stale
	// after a crash, planning and reopen fall back to a 32-byte header-hop scan
	// over the retained *valuelog.File.
	return atomicfile.WriteNoSync(path, out, 0o600)
}

func loadLeafGenerationFrameIndexForRetainedFile(path string, f *valuelog.File) (*valuelog.LeafFrameIndex, *leafGenerationRecordLengthIndex, bool, error) {
	if f == nil || f.File == nil {
		return nil, nil, false, valuelog.ErrFileNotFound
	}
	info, statErr := f.File.Stat()
	if statErr != nil {
		return nil, nil, false, statErr
	}
	actualSize := info.Size()
	if actualSize < 0 {
		return nil, nil, false, nil
	}
	rawFileID := page.ValueLogSegmentID(f.ID)
	if path == "" || rawFileID == 0 {
		return nil, nil, false, nil
	}
	// Never read a canonical on-disk .lenidx against an unlinked or replaced
	// retained file descriptor; fall back to scanning f.File directly.
	canonicalPath := strings.TrimSuffix(path, leafGenerationRecordLengthIndexSuffix)
	if canonicalPath == "" || canonicalPath == path {
		return nil, nil, false, nil
	}
	pathInfo, pathStatErr := os.Stat(canonicalPath)
	if pathStatErr != nil || !os.SameFile(info, pathInfo) {
		return nil, nil, false, nil
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, false, nil
		}
		return nil, nil, false, nil
	}
	minBytes := leafGenerationRecordLengthIndexHeaderSizeV2 + leafGenerationRecordLengthIndexTrailerSizeV2
	if len(raw) < minBytes {
		return nil, nil, false, nil
	}
	if string(raw[0:4]) != leafGenerationRecordLengthIndexMagic {
		return nil, nil, false, nil
	}
	version := binary.LittleEndian.Uint32(raw[4:8])
	if version != leafGenerationRecordLengthIndexVersion {
		return nil, nil, false, nil
	}
	gotRawFileID := binary.LittleEndian.Uint32(raw[8:12])
	if gotRawFileID != rawFileID {
		return nil, nil, false, nil
	}
	count64 := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	wantSidecarBytes := uint64(leafGenerationRecordLengthIndexHeaderSizeV2) + count64*8 + uint64(leafGenerationRecordLengthIndexTrailerSizeV2)
	if uint64(len(raw)) != wantSidecarBytes {
		return nil, nil, false, nil
	}
	checksumOff := len(raw) - leafGenerationRecordLengthIndexTrailerSizeV2
	wantCRC := binary.LittleEndian.Uint32(raw[checksumOff:])
	if crc.Checksum(raw[:checksumOff]) != wantCRC {
		return nil, nil, false, nil
	}

	sealedFileBytes := binary.LittleEndian.Uint64(raw[16:24])
	firstRecordCRC := binary.LittleEndian.Uint32(raw[24:28])
	lastRecordCRC := binary.LittleEndian.Uint32(raw[28:32])
	wantIdentityHash := binary.LittleEndian.Uint64(raw[32:40])
	flags := binary.LittleEndian.Uint32(raw[40:44])
	reserved := binary.LittleEndian.Uint32(raw[44:48])
	if reserved != 0 || flags&^tlgiV2KnownFlagsMask != 0 {
		return nil, nil, false, nil
	}
	if flags&tlgiV2FlagAuthoritativeContiguous == 0 || flags&tlgiV2FlagFastBlockCodecKnown == 0 {
		return nil, nil, false, nil
	}
	if uint64(actualSize) != sealedFileBytes {
		return nil, nil, false, nil
	}

	count := int(count64)
	hasFast := flags&tlgiV2FlagHasFastBlockCodec != 0
	if count == 0 {
		if sealedFileBytes != 0 || firstRecordCRC != 0 || lastRecordCRC != 0 {
			return nil, nil, false, nil
		}
		if flags&tlgiV2FlagFileIdentityKnown != 0 {
			actualIDHash, idOK := leafGenerationFileIdentityHash(f.File)
			if !idOK || actualIDHash != wantIdentityHash {
				return nil, nil, false, nil
			}
		}
		fidx := valuelog.NewLeafFrameIndex()
		fidx.SetHasFastBlockCodec(false)
		ridx := &leafGenerationRecordLengthIndex{
			codecObserved:     true,
			fileIdentityHash:  wantIdentityHash,
			fileIdentityKnown: flags&tlgiV2FlagFileIdentityKnown != 0,
		}
		return fidx.Seal(), ridx, true, nil
	}

	if actualSize < int64(valuelog.HeaderSize) || flags&tlgiV2FlagFileIdentityKnown == 0 {
		return nil, nil, false, nil
	}
	actualIDHash, idOK := leafGenerationFileIdentityHash(f.File)
	if !idOK || actualIDHash != wantIdentityHash {
		return nil, nil, false, nil
	}
	var actualFirstCRC [4]byte
	if _, err := f.File.ReadAt(actualFirstCRC[:], 0); err != nil {
		if errors.Is(err, os.ErrClosed) {
			return nil, nil, false, err
		}
		return nil, nil, false, nil
	}
	gotFirstCRC := binary.LittleEndian.Uint32(actualFirstCRC[:])
	if gotFirstCRC != firstRecordCRC {
		return nil, nil, false, nil
	}

	fidx := valuelog.NewLeafFrameIndexWithCapacity(count)
	ridx := &leafGenerationRecordLengthIndex{
		offsets:             make([]uint32, count),
		lengths:             make([]uint32, count),
		k8s:                 make([]uint8, count),
		hasFastBlockCodec:   hasFast,
		codecObserved:       true,
		sealedFileBytes:     sealedFileBytes,
		verifiedFileBytes:   sealedFileBytes,
		fileIdentityHash:    wantIdentityHash,
		firstRecordCRC:      firstRecordCRC,
		lastRecordCRC:       lastRecordCRC,
		firstRecordCRCKnown: true,
		lastRecordCRCKnown:  true,
		fileIdentityKnown:   true,
	}

	expectOffset64 := uint64(4)
	lastOffset64 := uint64(4)
	for i := 0; i < count; i++ {
		base := leafGenerationRecordLengthIndexHeaderSizeV2 + i*8
		entryOffset32 := binary.LittleEndian.Uint32(raw[base : base+4])
		metaWord := binary.LittleEndian.Uint32(raw[base+4 : base+8])
		len24 := metaWord & tlgiV2Len24Mask
		k8 := uint8(metaWord >> tlgiV2K8Shift)

		if len24 < uint32(valuelog.HeaderSize-4) || len24 >= tlgiV2Len24Overflow {
			return nil, nil, false, nil
		}
		if k8 > 0 && len24 < uint32(valuelog.HeaderSize-4+valuelog.FrameHeaderSize) {
			return nil, nil, false, nil
		}
		if uint32(expectOffset64) != entryOffset32 {
			return nil, nil, false, nil
		}
		end := expectOffset64 + uint64(len24)
		if i+1 < count {
			if end+4 > sealedFileBytes {
				return nil, nil, false, nil
			}
		} else if end != sealedFileBytes {
			return nil, nil, false, nil
		}

		lastOffset64 = expectOffset64
		fidx.NoteAppendedLeafFrame(expectOffset64, len24, k8, hasFast && i == 0)
		if expectOffset64 > uint64(^uint32(0)) || len(ridx.highOffsets) > 0 {
			if len(ridx.highOffsets) == 0 {
				ridx.highOffsets = make([]uint32, count)
			}
			ridx.highOffsets[i] = uint32(expectOffset64 >> 32)
		}
		ridx.offsets[i] = entryOffset32
		ridx.lengths[i] = len24
		ridx.k8s[i] = k8

		expectOffset64 = end + 4
	}

	if count == 1 {
		if lastRecordCRC != gotFirstCRC {
			return nil, nil, false, nil
		}
	} else {
		var actualLastCRC [4]byte
		if _, err := f.File.ReadAt(actualLastCRC[:], int64(lastOffset64-4)); err != nil {
			if errors.Is(err, os.ErrClosed) {
				return nil, nil, false, err
			}
			return nil, nil, false, nil
		}
		if binary.LittleEndian.Uint32(actualLastCRC[:]) != lastRecordCRC {
			return nil, nil, false, nil
		}
	}

	f.NoteVerifiedFileSize(actualSize)
	fidx.SetHasFastBlockCodec(hasFast)
	fidx.SetVerifiedFileBytes(sealedFileBytes)
	return fidx.Seal(), ridx, true, nil
}

func retainedFDMatchesCanonicalPath(fd *os.File, canonicalPath string) bool {
	if fd == nil || canonicalPath == "" {
		return false
	}
	fdInfo, err := fd.Stat()
	if err != nil {
		return false
	}
	pathInfo, err := os.Stat(canonicalPath)
	if err != nil {
		return false
	}
	return os.SameFile(fdInfo, pathInfo)
}

// ensureLeafGenerationFrameIndexForFile returns a validated per-segment
// LeafFrameIndex bound to the retained *valuelog.File f. On missing, v1,
// corrupt, or mismatched .lenidx files, it rebuilds the index via a one-time
// 32-byte header+frameHeader hop scan over f.File, caches it on f, and persists
// an upgraded TLGI v2 .lenidx when writable and f.File still matches f.Path.
func (db *DB) ensureLeafGenerationFrameIndexForFile(ctx context.Context, f *valuelog.File) (*valuelog.LeafFrameIndex, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if f == nil || f.File == nil {
		return nil, valuelog.ErrFileNotFound
	}
	writable := f.IsCurrentWritable()
	if cached := f.LeafFrameIndex(); cached != nil && cached.IsAuthoritative() {
		knownBytes := f.SizeNoStat()
		contig, coveredEnd := cached.ContiguousExtent()
		if contig {
			if writable {
				if coveredEnd > 0 && (knownBytes <= 0 || coveredEnd >= uint64(knownBytes)) {
					return cached, nil
				}
				if coveredEnd == 0 {
					if info, statErr := f.File.Stat(); statErr == nil && info.Size() == 0 {
						return cached, nil
					}
				}
			} else if cached.IsSealed() {
				verifiedBytes := cached.VerifiedFileBytes()
				if knownBytes > 0 && (coveredEnd == uint64(knownBytes) || verifiedBytes == uint64(knownBytes)) {
					return cached, nil
				}
				if info, statErr := f.File.Stat(); statErr == nil && info.Size() >= 0 {
					actualBytes := uint64(info.Size())
					if coveredEnd == actualBytes || verifiedBytes == actualBytes {
						if info.Size() > 0 {
							f.NoteVerifiedFileSize(info.Size())
						}
						return cached, nil
					}
				}
			} else {
				info, statErr := f.File.Stat()
				if statErr != nil {
					return nil, statErr
				}
				if info.Size() >= 0 && coveredEnd == uint64(info.Size()) {
					if info.Size() > 0 {
						f.NoteVerifiedFileSize(info.Size())
					}
					cached.SetVerifiedFileBytes(uint64(info.Size()))
					f.SetSealedLeafFrameIndex(cached)
					return f.LeafFrameIndex(), nil
				}
			}
		}
	}

	rawFileID := page.ValueLogSegmentID(f.ID)
	sidecarPath := ""
	if f.Path != "" {
		sidecarPath = f.Path + leafGenerationRecordLengthIndexSuffix
	} else if db != nil && db.dir != "" && rawFileID != 0 {
		sidecarPath = leafGenerationRecordLengthIndexPath(db.dir, rawFileID)
	}

	if !writable && sidecarPath != "" && rawFileID != 0 {
		loaded, rawIdx, ok, loadErr := loadLeafGenerationFrameIndexForRetainedFile(sidecarPath, f)
		if loadErr != nil {
			return nil, loadErr
		}
		if ok && loaded != nil {
			f.SetSealedLeafFrameIndex(loaded)
			if db != nil && rawIdx != nil {
				db.storeLeafGenerationRecordLengthIndex(rawFileID, rawIdx)
			}
			return f.LeafFrameIndex(), nil
		}
	}

	var validator func(recordOff, size int64) (bool, error)
	if db != nil && rawFileID != 0 && db.idx.Load() != nil && db.state.Load() != nil {
		validator = func(recordOff, size int64) (bool, error) {
			return db.isLeafGenerationRecordCommittedWithMode(ctx, rawFileID, recordOff, size, false)
		}
	}

	scannedRaw, err := scanLeafGenerationFrameIndexRecordWithContext(ctx, f, validator)
	if err != nil {
		return nil, err
	}

	if writable {
		fidx := scannedRaw.toLeafFrameIndex(false)
		f.MergeLeafFrameIndex(fidx)
		if db != nil && rawFileID != 0 {
			db.mergeLeafGenerationRecordLengthIndex(rawFileID, scannedRaw)
		}
		return f.LeafFrameIndex(), nil
	}

	fidx := scannedRaw.toLeafFrameIndex(true)
	if scannedRaw.verifiedFileBytes > 0 {
		f.NoteVerifiedFileSize(int64(scannedRaw.verifiedFileBytes))
	}
	f.SetSealedLeafFrameIndex(fidx)
	if db != nil && rawFileID != 0 {
		db.storeLeafGenerationRecordLengthIndex(rawFileID, scannedRaw)
	}
	if (db == nil || !db.readOnly) && sidecarPath != "" && rawFileID != 0 && scannedRaw.isContiguousTo(scannedRaw.sealedFileBytes) {
		canonicalPath := strings.TrimSuffix(sidecarPath, leafGenerationRecordLengthIndexSuffix)
		if retainedFDMatchesCanonicalPath(f.File, canonicalPath) {
			_ = saveLeafGenerationRecordLengthIndexFile(sidecarPath, rawFileID, scannedRaw)
		}
	}
	return f.LeafFrameIndex(), nil
}

func (db *DB) loadLeafGenerationRecordLengthIndex(rawFileID uint32) (*leafGenerationRecordLengthIndex, bool) {
	if db == nil || rawFileID == 0 {
		return nil, false
	}
	db.leafGenerationRecordLengthMu.RLock()
	idx := db.leafGenerationRecordLengthByFile[rawFileID]
	if idx != nil {
		idx = idx.clone()
	}
	db.leafGenerationRecordLengthMu.RUnlock()
	if idx == nil {
		return nil, false
	}
	return idx, true
}

func (db *DB) storeLeafGenerationRecordLengthIndex(rawFileID uint32, idx *leafGenerationRecordLengthIndex) {
	if db == nil || rawFileID == 0 || idx == nil {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	db.leafGenerationRecordLengthByFile[rawFileID] = idx.clone()
	db.leafGenerationRecordLengthMu.Unlock()
}

func (db *DB) mergeLeafGenerationRecordLengthIndex(rawFileID uint32, src *leafGenerationRecordLengthIndex) {
	if db == nil || rawFileID == 0 || src == nil {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	dst := db.leafGenerationRecordLengthByFile[rawFileID]
	if dst == nil {
		db.leafGenerationRecordLengthByFile[rawFileID] = src.clone()
		db.leafGenerationRecordLengthMu.Unlock()
		return
	}
	allCodecKnown := src.allCodecKnown()
	for i := range src.offsets {
		off := src.fullOffsetAt(i)
		_, unknownCodec := src.unknownCodecOffsets[off]
		_, unknownK := src.unknownKOffsets[off]
		codecKnown := allCodecKnown || (src.codecObserved && !unknownCodec)
		dst.addFrame(off, src.lengths[i], src.k8At(i), src.hasFastBlockCodec && codecKnown && i == 0, codecKnown, !unknownK)
	}
	if src.hasFastBlockCodec {
		dst.hasFastBlockCodec = true
	}
	db.leafGenerationRecordLengthMu.Unlock()
}

func (db *DB) registeredValueLogFileNoRefresh(allowTeardown bool, valueFileID uint32) *valuelog.File {
	if db == nil || valueFileID == 0 || (!allowTeardown && db.closing.Load()) {
		return nil
	}
	db.mu.RLock()
	vm := db.valueLogManager
	closing := !allowTeardown && db.closing.Load()
	var f *valuelog.File
	if vm != nil && !closing {
		f = vm.RegisteredFileNoRefresh(valueFileID)
	}
	db.mu.RUnlock()
	return f
}

func (db *DB) noteRegisteredValueLogFileFrame(valueFileID uint32, offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool, codecKnown bool, kKnown bool) {
	if db == nil || valueFileID == 0 || expectedLen == 0 {
		return
	}
	if f := db.registeredValueLogFileNoRefresh(false, valueFileID); f != nil {
		if codecKnown && kKnown {
			f.NoteAppendedLeafFrame(offset, expectedLen, k8, fastBlockCodec)
		} else if kKnown {
			f.NoteAppendedLeafLengthHint(offset, expectedLen, k8)
		} else {
			f.NoteAppendedLeafUnknownKHint(offset, expectedLen)
		}
	}
}

type leafFrameSyncDelta struct {
	offset      uint64
	expectedLen uint32
	k8          uint8
	codecKnown  bool
	kKnown      bool
}

func (db *DB) attachCachedLeafFrameIndexToRegisteredFile(fileID uint32) {
	if db == nil || fileID == 0 {
		return
	}
	rawFileID, ok := rawLeafGenerationFileID(fileID)
	if !ok || rawFileID == 0 {
		return
	}
	valueFileID := page.ValueLogFileID(rawFileID)
	f := db.registeredValueLogFileNoRefresh(false, valueFileID)
	if f == nil {
		return
	}

	cur := f.LeafFrameIndex()
	var sum valuelog.LeafFrameIndexSummary
	if cur != nil {
		sum = cur.Summary()
	}

	var (
		initial      *valuelog.LeafFrameIndex
		fullMerge    *valuelog.LeafFrameIndex
		tailDeltas   []leafFrameSyncDelta
		dbHasFast    bool
		dbCodecKnown bool
	)

	db.leafGenerationRecordLengthMu.RLock()
	idx := db.leafGenerationRecordLengthByFile[rawFileID]
	if idx == nil || len(idx.offsets) == 0 || len(idx.lengths) != len(idx.offsets) {
		db.leafGenerationRecordLengthMu.RUnlock()
		return
	}
	dbCount := len(idx.offsets)
	dbHasFast = idx.hasFastBlockCodec
	dbCodecKnown = idx.allCodecKnown()
	if cur == nil {
		initial = idx.toLeafFrameIndex(false)
		db.leafGenerationRecordLengthMu.RUnlock()
		if initial != nil {
			f.InitOrMergeLeafFrameIndex(initial)
		}
		return
	}

	dbFirst := idx.fullOffsetAt(0)
	dbLast := idx.fullOffsetAt(dbCount - 1)
	dbUnknownK := len(idx.unknownKOffsets)
	dbUnknownCodec := len(idx.unknownCodecOffsets)

	// Fast O(1) zero-allocation steady-state short-circuit when f's live index
	// already received all frames and authority upgrades from the writer observer.
	if sum.Count == dbCount &&
		sum.FirstOffset == dbFirst &&
		sum.LastOffset == dbLast &&
		sum.UnknownKCount <= dbUnknownK &&
		sum.UnknownCodecCount <= dbUnknownCodec &&
		(!dbHasFast || sum.HasFastBlockCodec) &&
		(!dbCodecKnown || sum.FastBlockCodecKnown) {
		db.leafGenerationRecordLengthMu.RUnlock()
		return
	}

	// O(Delta) tail propagation when f already matches [0..sum.Count-1] and is
	// only missing newly appended tail entries.
	if sum.Count > 0 &&
		sum.Count < dbCount &&
		sum.FirstOffset == dbFirst &&
		idx.fullOffsetAt(sum.Count-1) == sum.LastOffset &&
		sum.UnknownKCount <= dbUnknownK &&
		sum.UnknownCodecCount <= dbUnknownCodec {
		tailDeltas = make([]leafFrameSyncDelta, 0, dbCount-sum.Count)
		for i := sum.Count; i < dbCount; i++ {
			off := idx.fullOffsetAt(i)
			_, unknownK := idx.unknownKOffsets[off]
			_, unknownCodec := idx.unknownCodecOffsets[off]
			tailDeltas = append(tailDeltas, leafFrameSyncDelta{
				offset:      off,
				expectedLen: idx.lengths[i],
				k8:          idx.k8At(i),
				codecKnown:  dbCodecKnown || (idx.codecObserved && !unknownCodec),
				kKnown:      !unknownK,
			})
		}
		db.leafGenerationRecordLengthMu.RUnlock()

		for i, d := range tailDeltas {
			f.NoteLeafFrame(d.offset, d.expectedLen, d.k8, dbHasFast && d.codecKnown && i == 0, d.codecKnown, d.kKnown)
		}
		if dbCodecKnown && !sum.FastBlockCodecKnown {
			if live := f.LeafFrameIndex(); live != nil && !live.IsSealed() {
				live.SetHasFastBlockCodec(dbHasFast)
			}
		}
		return
	}

	fullMerge = idx.toLeafFrameIndex(false)
	db.leafGenerationRecordLengthMu.RUnlock()
	if fullMerge != nil {
		f.MergeLeafFrameIndex(fullMerge)
	}
}

// NoteProducedLeafGenerationFrame records live per-frame metadata produced by a
// leaf-log writer, preserving unknown-K / unknown-codec flags when a copy-through
// raw record header could not be parsed.
func (db *DB) NoteProducedLeafGenerationFrame(meta valuelog.ProducedLeafFrameMeta) {
	if db == nil || meta.FileID == 0 || meta.ExpectedLen == 0 {
		return
	}
	rawFileID, ok := rawLeafGenerationFileID(meta.FileID)
	if !ok || rawFileID == 0 {
		return
	}
	db.noteLeafGenerationFrameRawWithKnown(
		rawFileID,
		meta.Offset,
		meta.ExpectedLen,
		meta.K,
		meta.FastBlockCodec,
		meta.CodecKnown,
		meta.KKnown,
	)
}

// NoteLeafGenerationFrame records live per-frame metadata produced by a
// leaf-log writer with zero syscalls, updating both DB's sidecar builder and
// the registered active *valuelog.File when present.
func (db *DB) NoteLeafGenerationFrame(fileID uint32, offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool) {
	if db == nil || fileID == 0 || expectedLen == 0 {
		return
	}
	rawFileID, ok := rawLeafGenerationFileID(fileID)
	if !ok || rawFileID == 0 {
		return
	}
	db.noteLeafGenerationFrameRawWithKnown(rawFileID, offset, expectedLen, k8, fastBlockCodec, true, true)
}

func (db *DB) noteLeafGenerationFrameRaw(rawFileID uint32, offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool) {
	db.noteLeafGenerationFrameRawWithKnown(rawFileID, offset, expectedLen, k8, fastBlockCodec, true, true)
}

func (db *DB) noteLeafGenerationFrameRawWithKnown(rawFileID uint32, offset uint64, expectedLen uint32, k8 uint8, fastBlockCodec bool, codecKnown bool, kKnown bool) {
	if db == nil || rawFileID == 0 || expectedLen == 0 {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	idx := db.leafGenerationRecordLengthByFile[rawFileID]
	if idx == nil {
		idx = &leafGenerationRecordLengthIndex{}
		db.leafGenerationRecordLengthByFile[rawFileID] = idx
	}
	idx.addFrame(offset, expectedLen, k8, fastBlockCodec, codecKnown, kKnown)
	db.leafGenerationRecordLengthMu.Unlock()

	db.noteRegisteredValueLogFileFrame(page.ValueLogFileID(rawFileID), offset, expectedLen, k8, fastBlockCodec, codecKnown, kKnown)
}

func (db *DB) noteLeafGenerationRecordLengthRaw(rawFileID uint32, offset uint64, recordLen uint32) {
	db.noteLeafGenerationRecordLengthRawWithK(rawFileID, offset, recordLen, 0, false)
}

func (db *DB) noteLeafGenerationRecordLengthFromLeafPtr(ptr page.LeafLogPtr, recordLen uint32) {
	if db == nil || ptr.FileID == 0 || recordLen == 0 {
		return
	}
	if page.ValuePtrIsGrouped(ptr.ValuePtr()) {
		// A single LeafLogPtr from a grouped frame does not prove whether K == 1
		// or K > 1; record length without fabricating ungrouped k8 == 0.
		db.noteLeafGenerationRecordLengthRawWithK(ptr.FileID, ptr.Offset, recordLen, 0, false)
		return
	}
	db.noteLeafGenerationRecordLengthRawWithK(ptr.FileID, ptr.Offset, recordLen, 0, true)
}

func (db *DB) noteLeafGenerationRecordLengthRawWithK(rawFileID uint32, offset uint64, recordLen uint32, k8 uint8, kKnown bool) {
	if db == nil || rawFileID == 0 || recordLen == 0 {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	idx := db.leafGenerationRecordLengthByFile[rawFileID]
	if idx == nil {
		idx = &leafGenerationRecordLengthIndex{}
		db.leafGenerationRecordLengthByFile[rawFileID] = idx
	}
	idx.addFrame(offset, recordLen, k8, false, false, kKnown)
	db.leafGenerationRecordLengthMu.Unlock()

	db.noteRegisteredValueLogFileFrame(page.ValueLogFileID(rawFileID), offset, recordLen, k8, false, false, kKnown)
}

func (db *DB) noteLeafGenerationRecordLengthsBatch(ptrs []page.LeafLogPtr, fallbackRecordLen uint32) {
	if db == nil || len(ptrs) == 0 {
		return
	}
	type fileHint struct {
		valueFileID uint32
		offset      uint64
		recordLen   uint32
		k8          uint8
		kKnown      bool
	}
	var regHints []fileHint
	collectReg := !db.closing.Load()

	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	var lastFileID uint32
	var lastIdx *leafGenerationRecordLengthIndex
	for start := 0; start < len(ptrs); {
		first := ptrs[start]
		end := start + 1
		if first.FileID != 0 {
			for end < len(ptrs) && ptrs[end].FileID == first.FileID && ptrs[end].Offset == first.Offset {
				end++
			}
		}
		if first.FileID == 0 {
			start = end
			continue
		}
		recordLen := first.RecordLength()
		if recordLen == 0 {
			recordLen = fallbackRecordLen
		}
		if recordLen == 0 {
			start = end
			continue
		}
		k8 := uint8(0)
		kKnown := false
		runLen := end - start
		if page.ValuePtrIsGrouped(first.ValuePtr()) {
			if runLen >= 1 && runLen <= valuelog.MaxFrameK {
				k8 = uint8(runLen)
				kKnown = true
			}
		} else if runLen == 1 {
			kKnown = true
		}
		if first.FileID != lastFileID || lastIdx == nil {
			lastIdx = db.leafGenerationRecordLengthByFile[first.FileID]
			if lastIdx == nil {
				lastIdx = &leafGenerationRecordLengthIndex{}
				db.leafGenerationRecordLengthByFile[first.FileID] = lastIdx
			}
			lastFileID = first.FileID
		}
		lastIdx.addFrame(first.Offset, recordLen, k8, false, false, kKnown)
		if collectReg {
			regHints = append(regHints, fileHint{
				valueFileID: first.ValueLogFileID(),
				offset:      first.Offset,
				recordLen:   recordLen,
				k8:          k8,
				kKnown:      kKnown,
			})
		}
		start = end
	}
	db.leafGenerationRecordLengthMu.Unlock()

	if collectReg && len(regHints) > 0 {
		var lastValID uint32
		var lastFile *valuelog.File
		for _, h := range regHints {
			if h.valueFileID != lastValID {
				lastFile = db.registeredValueLogFileNoRefresh(false, h.valueFileID)
				lastValID = h.valueFileID
			}
			if lastFile != nil {
				if h.kKnown {
					lastFile.NoteAppendedLeafLengthHint(h.offset, h.recordLen, h.k8)
				} else {
					lastFile.NoteAppendedLeafUnknownKHint(h.offset, h.recordLen)
				}
			}
		}
	}
}

func (db *DB) NoteLeafGenerationRecordLength(ptr page.ValuePtr) {
	if db == nil || ptr.FileID == 0 {
		return
	}
	recordLen := page.ValuePtrRecordLength(ptr)
	if recordLen == 0 {
		return
	}
	rawFileID, ok := rawLeafGenerationFileID(ptr.FileID)
	if !ok {
		return
	}
	if page.ValuePtrIsGrouped(ptr) {
		// Never fabricate ungrouped k8 == 0 on a grouped single pointer whose
		// total sub-leaf count K is unknown.
		db.noteLeafGenerationRecordLengthRawWithK(rawFileID, ptr.Offset, recordLen, 0, false)
		return
	}
	db.noteLeafGenerationRecordLengthRawWithK(rawFileID, ptr.Offset, recordLen, 0, true)
}

func (db *DB) NoteLeafGenerationRecordLengths(ptrs []page.ValuePtr) {
	if db == nil || len(ptrs) == 0 {
		return
	}
	type fileHint struct {
		valueFileID uint32
		offset      uint64
		recordLen   uint32
		k8          uint8
		kKnown      bool
	}
	var regHints []fileHint
	collectReg := !db.closing.Load()

	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	var lastFileID uint32
	var lastIdx *leafGenerationRecordLengthIndex
	for start := 0; start < len(ptrs); {
		ptr := ptrs[start]
		end := start + 1
		if ptr.FileID != 0 {
			for end < len(ptrs) && ptrs[end].FileID == ptr.FileID && ptrs[end].Offset == ptr.Offset {
				end++
			}
		}
		if ptr.FileID == 0 {
			start = end
			continue
		}
		recordLen := page.ValuePtrRecordLength(ptr)
		if recordLen == 0 {
			start = end
			continue
		}
		rawFileID, ok := rawLeafGenerationFileID(ptr.FileID)
		if !ok || rawFileID == 0 {
			start = end
			continue
		}
		k8 := uint8(0)
		kKnown := false
		runLen := end - start
		if page.ValuePtrIsGrouped(ptr) {
			if runLen >= 1 && runLen <= valuelog.MaxFrameK {
				k8 = uint8(runLen)
				kKnown = true
			}
		} else if runLen == 1 {
			kKnown = true
		}
		if rawFileID != lastFileID || lastIdx == nil {
			lastIdx = db.leafGenerationRecordLengthByFile[rawFileID]
			if lastIdx == nil {
				lastIdx = &leafGenerationRecordLengthIndex{}
				db.leafGenerationRecordLengthByFile[rawFileID] = lastIdx
			}
			lastFileID = rawFileID
		}
		lastIdx.addFrame(ptr.Offset, recordLen, k8, false, false, kKnown)
		if collectReg {
			regHints = append(regHints, fileHint{
				valueFileID: page.ValueLogFileID(rawFileID),
				offset:      ptr.Offset,
				recordLen:   recordLen,
				k8:          k8,
				kKnown:      kKnown,
			})
		}
		start = end
	}
	db.leafGenerationRecordLengthMu.Unlock()

	if collectReg && len(regHints) > 0 {
		var lastValID uint32
		var lastFile *valuelog.File
		for _, h := range regHints {
			if h.valueFileID != lastValID {
				lastFile = db.registeredValueLogFileNoRefresh(false, h.valueFileID)
				lastValID = h.valueFileID
			}
			if lastFile != nil {
				if h.kKnown {
					lastFile.NoteAppendedLeafLengthHint(h.offset, h.recordLen, h.k8)
				} else {
					lastFile.NoteAppendedLeafUnknownKHint(h.offset, h.recordLen)
				}
			}
		}
	}
}

func (db *DB) queueDeferredLeafGenerationRecordLengthIndexes(rawFileIDs []uint32) {
	if db == nil || db.readOnly || len(rawFileIDs) == 0 {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationDeferredRecordLengthFileIDs == nil {
		db.leafGenerationDeferredRecordLengthFileIDs = make(map[uint32]struct{}, len(rawFileIDs))
	}
	for _, rawFileID := range rawFileIDs {
		if rawFileID != 0 {
			db.leafGenerationDeferredRecordLengthFileIDs[rawFileID] = struct{}{}
		}
	}
	db.leafGenerationRecordLengthMu.Unlock()
}

func (db *DB) flushDeferredLeafGenerationRecordLengthIndexes() {
	db.flushDeferredLeafGenerationRecordLengthIndexesWithMode(context.Background(), false)
}

func (db *DB) flushDeferredLeafGenerationRecordLengthIndexesWithContext(ctx context.Context) {
	db.flushDeferredLeafGenerationRecordLengthIndexesWithMode(ctx, false)
}

func (db *DB) flushDeferredLeafGenerationRecordLengthIndexesOnClose() {
	db.flushDeferredLeafGenerationRecordLengthIndexesWithMode(context.Background(), true)
}

func (db *DB) flushDeferredLeafGenerationRecordLengthIndexesWithMode(ctx context.Context, teardown bool) {
	if db == nil || db.readOnly {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if len(db.leafGenerationDeferredRecordLengthFileIDs) == 0 {
		db.leafGenerationRecordLengthMu.Unlock()
		return
	}
	pending := make([]uint32, 0, len(db.leafGenerationDeferredRecordLengthFileIDs))
	for rawFileID := range db.leafGenerationDeferredRecordLengthFileIDs {
		pending = append(pending, rawFileID)
	}
	clear(db.leafGenerationDeferredRecordLengthFileIDs)
	db.leafGenerationRecordLengthMu.Unlock()

	sort.Slice(pending, func(i, j int) bool { return pending[i] < pending[j] })
	live := pending[:0]
	for _, rawFileID := range pending {
		if rawFileID == 0 {
			continue
		}
		if _, err := os.Stat(leafGenerationFallbackPath(db.dir, rawFileID)); err != nil {
			continue
		}
		live = append(live, rawFileID)
	}
	if len(live) > 0 {
		db.persistLeafGenerationRecordLengthIndexesWithMode(ctx, live, teardown)
	}
}

func (db *DB) persistLeafGenerationRecordLengthIndex(rawFileID uint32) (sourceErr, indexErr error) {
	return db.persistLeafGenerationRecordLengthIndexWithMode(context.Background(), rawFileID, false)
}

func (db *DB) enrichAndAttachPersistedLeafFrameIndex(ctx context.Context, rawFileID uint32, idx *leafGenerationRecordLengthIndex, teardown bool) *leafGenerationRecordLengthIndex {
	if db == nil || rawFileID == 0 || idx == nil || len(idx.offsets) != len(idx.lengths) {
		return idx
	}
	valueFileID := page.ValueLogFileID(rawFileID)
	segPath := leafGenerationFallbackPath(db.dir, rawFileID)

	// Enrich firstRecordCRC, lastRecordCRC, fileIdentityHash, and sealedFileBytes
	// (plus any missing K/codec flags from length-only hints) when the segment on
	// disk matches idx's contiguous extent.
	if segPath != "" && (len(idx.offsets) == 0 && !idx.fileIdentityKnown ||
		len(idx.offsets) > 0 && (!idx.firstRecordCRCKnown || !idx.lastRecordCRCKnown || !idx.fileIdentityKnown || idx.sealedFileBytes == 0 || !idx.allCodecKnown() || !idx.allKKnown())) {
		if osFile, err := os.Open(segPath); err == nil {
			if info, statErr := osFile.Stat(); statErr == nil && info.Size() >= 0 {
				sizeU64 := uint64(info.Size())
				if len(idx.offsets) == 0 && sizeU64 == 0 {
					if idHash, idOK := leafGenerationFileIdentityHash(osFile); idOK {
						idx.fileIdentityHash = idHash
						idx.fileIdentityKnown = true
						db.storeLeafGenerationRecordLengthIndex(rawFileID, idx)
					}
				} else if info.Size() >= int64(valuelog.HeaderSize) && idx.isContiguousTo(sizeU64) {
					if !idx.allCodecKnown() || !idx.allKKnown() {
						seg := &valuelog.File{ID: valueFileID, Path: segPath, File: osFile}
						var validator func(recordOff, size int64) (bool, error)
						if db.idx.Load() != nil && db.state.Load() != nil {
							validator = func(recordOff, size int64) (bool, error) {
								return db.isLeafGenerationRecordCommittedWithMode(ctx, rawFileID, recordOff, size, teardown)
							}
						}
						if scanned, scanErr := scanLeafGenerationFrameIndexRecordWithContext(ctx, seg, validator); scanErr == nil && scanned != nil && scanned.isContiguousTo(sizeU64) {
							idx = scanned
							db.storeLeafGenerationRecordLengthIndex(rawFileID, idx)
						}
					}
					dirty := false
					if idHash, idOK := leafGenerationFileIdentityHash(osFile); idOK && (!idx.fileIdentityKnown || idx.fileIdentityHash != idHash) {
						idx.fileIdentityHash = idHash
						idx.fileIdentityKnown = true
						dirty = true
					}
					if !idx.firstRecordCRCKnown || idx.sealedFileBytes != sizeU64 {
						var crcBuf [4]byte
						if _, readErr := osFile.ReadAt(crcBuf[:], 0); readErr == nil {
							idx.firstRecordCRC = binary.LittleEndian.Uint32(crcBuf[:])
							idx.firstRecordCRCKnown = true
							idx.sealedFileBytes = sizeU64
							idx.verifiedFileBytes = sizeU64
							dirty = true
						}
					}
					if idx.firstRecordCRCKnown && !idx.lastRecordCRCKnown {
						if len(idx.offsets) == 1 {
							idx.lastRecordCRC = idx.firstRecordCRC
							idx.lastRecordCRCKnown = true
							dirty = true
						} else {
							lastOff := idx.fullOffsetAt(len(idx.offsets) - 1)
							if lastOff >= 4 {
								var lastBuf [4]byte
								if _, readErr := osFile.ReadAt(lastBuf[:], int64(lastOff-4)); readErr == nil {
									idx.lastRecordCRC = binary.LittleEndian.Uint32(lastBuf[:])
									idx.lastRecordCRCKnown = true
									dirty = true
								}
							}
						}
					}
					if dirty {
						db.storeLeafGenerationRecordLengthIndex(rawFileID, idx)
					}
				}
			}
			_ = osFile.Close()
		}
	}

	// Warm the registered *valuelog.File in RAM when idx matches the retained FD.
	if regFile := db.registeredValueLogFileNoRefresh(teardown, valueFileID); regFile != nil && regFile.File != nil {
		if regFile.IsCurrentWritable() {
			if segPath == "" || retainedFDMatchesCanonicalPath(regFile.File, segPath) {
				if fidx := idx.toLeafFrameIndex(false); fidx != nil {
					regFile.MergeLeafFrameIndex(fidx)
				}
			}
			return idx
		}
		if !idx.allKKnown() || !idx.allCodecKnown() {
			return idx
		}
		if segPath != "" && !retainedFDMatchesCanonicalPath(regFile.File, segPath) {
			return idx
		}
		if info, err := regFile.File.Stat(); err == nil && info.Size() >= 0 {
			sizeU64 := uint64(info.Size())
			matchesFD := false
			if len(idx.offsets) == 0 && sizeU64 == 0 {
				if !idx.fileIdentityKnown {
					matchesFD = true
				} else if idHash, idOK := leafGenerationFileIdentityHash(regFile.File); idOK && idHash == idx.fileIdentityHash {
					matchesFD = true
				}
			} else if idx.firstRecordCRCKnown && idx.lastRecordCRCKnown && idx.sealedFileBytes == sizeU64 && idx.isContiguousTo(sizeU64) {
				idMatches := true
				if idx.fileIdentityKnown {
					idHash, idOK := leafGenerationFileIdentityHash(regFile.File)
					idMatches = idOK && idHash == idx.fileIdentityHash
				}
				if idMatches {
					var crcBuf [4]byte
					if _, readErr := regFile.File.ReadAt(crcBuf[:], 0); readErr == nil && binary.LittleEndian.Uint32(crcBuf[:]) == idx.firstRecordCRC {
						if len(idx.offsets) == 1 {
							matchesFD = idx.lastRecordCRC == idx.firstRecordCRC
						} else {
							lastOff := idx.fullOffsetAt(len(idx.offsets) - 1)
							var lastBuf [4]byte
							if lastOff >= 4 {
								if _, lastErr := regFile.File.ReadAt(lastBuf[:], int64(lastOff-4)); lastErr == nil && binary.LittleEndian.Uint32(lastBuf[:]) == idx.lastRecordCRC {
									matchesFD = true
								}
							}
						}
					}
				}
			}
			if matchesFD {
				if sizeU64 > 0 {
					regFile.NoteVerifiedFileSize(info.Size())
				}
				if fidx := idx.toLeafFrameIndex(true); fidx != nil {
					regFile.SetSealedLeafFrameIndex(fidx)
				}
			}
		}
	}
	return idx
}

func (db *DB) persistLeafGenerationRecordLengthIndexWithMode(ctx context.Context, rawFileID uint32, teardown bool) (sourceErr, indexErr error) {
	if db == nil || db.readOnly || rawFileID == 0 {
		return nil, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		db.queueDeferredLeafGenerationRecordLengthIndexes([]uint32{rawFileID})
		return nil, nil
	}
	idx, ok := db.loadLeafGenerationRecordLengthIndex(rawFileID)
	if !ok {
		var err error
		idx, err = db.scanLeafGenerationRecordLengthIndexFromDiskWithMode(ctx, rawFileID, teardown)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil
			}
			if isTransientLeafGenerationExtentCheckErr(err) {
				// Close() snapshot-admission refusal, caller cancellation, or
				// concurrent root-capture staleness is transient, not source
				// corruption; requeue for a later/Close flush instead of
				// retaining a permanent error.
				db.queueDeferredLeafGenerationRecordLengthIndexes([]uint32{rawFileID})
				return nil, nil
			}
			return err, nil
		}
		db.storeLeafGenerationRecordLengthIndex(rawFileID, idx)
	}
	idx = db.enrichAndAttachPersistedLeafFrameIndex(ctx, rawFileID, idx, teardown)
	return nil, saveLeafGenerationRecordLengthIndexFile(leafGenerationRecordLengthIndexPath(db.dir, rawFileID), rawFileID, idx)
}

func (db *DB) scanLeafGenerationRecordLengthIndexFromDisk(rawFileID uint32) (*leafGenerationRecordLengthIndex, error) {
	return db.scanLeafGenerationRecordLengthIndexFromDiskWithMode(context.Background(), rawFileID, false)
}

func (db *DB) scanLeafGenerationRecordLengthIndexFromDiskWithMode(ctx context.Context, rawFileID uint32, teardown bool) (*leafGenerationRecordLengthIndex, error) {
	if db == nil || rawFileID == 0 {
		return &leafGenerationRecordLengthIndex{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	path := leafGenerationFallbackPath(db.dir, rawFileID)
	var validator func(recordOff, size int64) (bool, error)
	if db.idx.Load() != nil && db.state.Load() != nil {
		validator = func(recordOff, size int64) (bool, error) {
			return db.isLeafGenerationRecordCommittedWithMode(ctx, rawFileID, recordOff, size, teardown)
		}
	}
	return scanLeafGenerationRecordLengthIndexPathWithContext(
		ctx,
		path,
		page.ValueLogFileID(rawFileID),
		validator,
	)
}

func (db *DB) isLeafGenerationRecordCommitted(rawFileID uint32, recordOff, size int64) (bool, error) {
	return db.isLeafGenerationRecordCommittedWithMode(context.Background(), rawFileID, recordOff, size, false)
}

func (db *DB) isLeafGenerationRecordCommittedWithMode(ctx context.Context, rawFileID uint32, recordOff, size int64, teardown bool) (bool, error) {
	if db == nil || rawFileID == 0 {
		return true, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	var (
		snap      *Snapshot
		reader    tree.ValueLogReader
		closeSnap bool
		recSet    *RecoverableRootSet
	)
	defer func() {
		if recSet != nil {
			recSet.Release()
		}
		if closeSnap && snap != nil {
			_ = snap.Close()
		}
	}()

	// Collect all committed roots from the recoverable root set (active visible
	// snapshot plus all durable recovery slots), including collection base and
	// overlay roots referenced via system-tree descriptors, without acquiring
	// maintenanceMu. Retry if capture races with a newer publication or cutover
	// so snap's ValueLogSet always covers every captured root's descriptors.
	var lastCapErr error
	for attempt := 0; attempt < 3; attempt++ {
		if closeSnap && snap != nil {
			_ = snap.Close()
			snap = nil
			closeSnap = false
		}
		if teardown {
			// Teardown-only view after Close has set closing and drained
			// publication under maintenanceMu (without reopening public
			// snapshot admission).
			idx := db.idx.Load()
			state := db.state.Load()
			if idx == nil || state == nil || idx.pager == nil {
				return true, errors.New("leaf generation extent check: teardown index unavailable")
			}
			snap = &Snapshot{snapshotBody: &snapshotBody{db: db, idx: idx, state: state}}
			reader = db.valueLogManager
		} else {
			snap = db.AcquireSnapshot()
			if snap == nil || snap.state == nil || snap.idx == nil || snap.idx.pager == nil {
				if snap != nil {
					_ = snap.Close()
					snap = nil
				}
				if db.closing.Load() {
					return true, errLeafGenerationExtentCheckClosing
				}
				return true, errors.New("leaf generation extent check: snapshot unavailable")
			}
			reader = &snap.reader
			closeSnap = true
		}

		capSet, retry, capErr := db.tryCaptureRecoverableRootSet(snap)
		if capErr != nil {
			if capSet != nil {
				capSet.Release()
			}
			if !teardown && db.closing.Load() && (errors.Is(capErr, rootpublication.ErrClosed) || errors.Is(capErr, ErrClosed)) {
				return true, errLeafGenerationExtentCheckClosing
			}
			lastCapErr = capErr
			break
		}
		if retry || capSet == nil {
			if capSet != nil {
				capSet.Release()
			}
			continue
		}
		if !teardown {
			// Ensure snap's fixed ValueLogSet is at least as new as every
			// captured root so pointer-backed collection descriptors in newly
			// registered value-log segments are always readable through reader.
			newerRootCaptured := false
			for _, r := range capSet.Roots() {
				if r.CommitSeq > snap.state.CommitSeq {
					newerRootCaptured = true
					break
				}
			}
			if newerRootCaptured {
				capSet.Release()
				continue
			}
		}
		recSet = capSet
		break
	}
	if recSet == nil {
		if lastCapErr != nil {
			return true, lastCapErr
		}
		return true, ErrRecoverableRootSetStale
	}

	var roots []uint64
	appendRoot := func(id uint64) {
		if id == 0 {
			return
		}
		for _, existing := range roots {
			if existing == id {
				return
			}
		}
		roots = append(roots, id)
	}
	var sysRoots []uint64
	appendSysRoot := func(id uint64) {
		if id == 0 {
			return
		}
		for _, existing := range sysRoots {
			if existing == id {
				return
			}
		}
		sysRoots = append(sysRoots, id)
		appendRoot(id)
	}
	appendRoot(snap.state.RootPageID)
	appendSysRoot(snap.state.SystemRootPageID)
	for _, r := range recSet.Roots() {
		appendRoot(r.UserRootPageID)
		appendSysRoot(r.SystemRootPageID)
	}
	for _, sysRootID := range sysRoots {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		descs, err := vacuumCollectCollectionRootDescriptorsWithContext(ctx, snap.idx.pager, reader, sysRootID)
		if err != nil {
			return true, fmt.Errorf("leaf generation extent check: collect collection descriptors for system root %d: %w", sysRootID, err)
		}
		for _, desc := range descs {
			appendRoot(desc.rootID)
		}
	}

	checkLeafPtr := func(ptr page.LeafLogPtr) bool {
		if ptr.FileID != rawFileID {
			return false
		}
		if size <= 0 {
			return true
		}
		if ptr.Offset >= 4 && int64(ptr.Offset)-4 >= recordOff {
			return true
		}
		if recLen := int64(ptr.RecordLength()); recLen > 0 && int64(ptr.Offset)+recLen > size {
			return true
		}
		return false
	}

	visited := make(map[uint64]struct{}, 64)
	stack := make([]uint64, 0, len(roots)+16)
	stack = append(stack, roots...)
	committed := false
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		pageID := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if pageID == 0 {
			continue
		}
		if _, seen := visited[pageID]; seen {
			continue
		}
		visited[pageID] = struct{}{}
		raw, err := snap.idx.pager.Get(pageID)
		if err != nil {
			return true, err
		}
		n := node.NewNodeView(raw)
		if snap.idx.pager.VerifyOnRead() || !snap.idx.pager.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return true, fmt.Errorf("leaf generation extent check: checksum mismatch on page %d", pageID)
			}
			if !snap.idx.pager.VerifyOnRead() {
				snap.idx.pager.MarkVerified(pageID)
			}
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			dir, err := node.DecodePrimaryDirectory(raw)
			if err != nil {
				return true, err
			}
			base, _ := dir.Base()
			if base.Ref.Kind == page.ChildRefPage && base.Ref.Page != 0 {
				stack = append(stack, base.Ref.Page)
			}
			for i := 0; i < dir.Count(); i++ {
				component, err := dir.Entry(i)
				if err != nil {
					return true, err
				}
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind == page.ChildRefPage && component.Operand.Ref.Page != 0 {
					stack = append(stack, component.Operand.Ref.Page)
				} else if component.Operand.Ref.Kind == page.ChildRefLeafLog && checkLeafPtr(component.Operand.Ref.Log) {
					return true, nil
				}
			}
		case page.PageTypeInternal:
			err := n.WalkInternalChildren(&stack, func(ptr page.LeafLogPtr) error {
				if checkLeafPtr(ptr) {
					committed = true
					return errLeafRecordCommittedStop
				}
				return nil
			})
			if errors.Is(err, errLeafRecordCommittedStop) || committed {
				return true, nil
			}
			if err != nil {
				return true, err
			}
		case page.PageTypeLeaf:
			// Inline leaf page contains no outer leaf-log pointers.
		default:
			return true, fmt.Errorf("leaf generation extent check: unexpected page type %d on page %d", n.Type(), pageID)
		}
	}
	return false, nil
}

var (
	errLeafRecordCommittedStop          = errors.New("leaf generation record committed")
	errLeafGenerationExtentCheckClosing = errors.New("leaf generation extent check: database closing")
)

func isTransientLeafGenerationExtentCheckErr(err error) bool {
	return errors.Is(err, errLeafGenerationExtentCheckClosing) ||
		errors.Is(err, ErrRecoverableRootSetStale) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded)
}

// scanLeafGenerationFrameIndexWithContext builds a sealed LeafFrameIndex via a
// 32-byte (HeaderSize + FrameHeaderSize) header-hop scan over the retained
// segment descriptor seg.File without reading frame payloads.
func scanLeafGenerationFrameIndexWithContext(ctx context.Context, seg *valuelog.File, isCommitted func(recordOff, size int64) (bool, error)) (*valuelog.LeafFrameIndex, error) {
	raw, err := scanLeafGenerationFrameIndexRecordWithContext(ctx, seg, isCommitted)
	if err != nil {
		return nil, err
	}
	return raw.toLeafFrameIndex(true), nil
}

func scanLeafGenerationFrameIndexRecordWithContext(ctx context.Context, seg *valuelog.File, isCommitted func(recordOff, size int64) (bool, error)) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationFrameIndexRecordInternal(ctx, seg, isCommitted, true)
}

func scanLeafGenerationFrameIndexRecordInternal(
	ctx context.Context,
	seg *valuelog.File,
	isCommitted func(recordOff, size int64) (bool, error),
	headerHopHook bool,
) (*leafGenerationRecordLengthIndex, error) {
	if seg == nil || seg.File == nil {
		return &leafGenerationRecordLengthIndex{codecObserved: true}, nil
	}
	if seg.ID != 0 {
		rawID := page.ValueLogSegmentID(seg.ID)
		if headerHopHook {
			runLeafGenerationFrameIndexScanHook(rawID)
		} else {
			runLeafGenerationRecordLengthIndexScanHook(rawID)
		}
	}
	info, statErr := seg.File.Stat()
	if statErr != nil {
		return nil, statErr
	}
	size := info.Size()
	if size <= 0 {
		if s := fileSize(seg); s > 0 {
			size = s
		}
	}
	if size <= 0 {
		if isCommitted != nil {
			committed, checkErr := isCommitted(0, 0)
			if isTransientLeafGenerationExtentCheckErr(checkErr) {
				return nil, checkErr
			}
			if checkErr != nil || committed {
				return nil, fmt.Errorf("leaf generation plan: truncated empty segment at %s", seg.Path)
			}
		}
		out := &leafGenerationRecordLengthIndex{codecObserved: true}
		if idHash, idOK := leafGenerationFileIdentityHash(seg.File); idOK {
			out.fileIdentityHash = idHash
			out.fileIdentityKnown = true
		}
		return out, nil
	}
	if size < int64(valuelog.HeaderSize) {
		if isCommitted != nil {
			committed, checkErr := isCommitted(0, size)
			if isTransientLeafGenerationExtentCheckErr(checkErr) {
				return nil, checkErr
			}
			if checkErr == nil && !committed {
				return &leafGenerationRecordLengthIndex{
					codecObserved:     true,
					verifiedFileBytes: uint64(size),
				}, nil
			}
		}
		return nil, fmt.Errorf("leaf generation plan: truncated header at %s offset=0", seg.Path)
	}

	estimated := int(size / 4096)
	if estimated < 16 {
		estimated = 16
	}
	idx := &leafGenerationRecordLengthIndex{
		offsets:           make([]uint32, 0, estimated),
		lengths:           make([]uint32, 0, estimated),
		k8s:               make([]uint8, 0, estimated),
		codecObserved:     true,
		verifiedFileBytes: uint64(size),
	}

	var (
		hdrBuf [leafGenerationFrameHeaderHopBytes]byte
		off    int64
		steps  int
	)
	for off+int64(valuelog.HeaderSize) <= size {
		if ctx != nil && steps&255 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		steps++

		toRead := int64(leafGenerationFrameHeaderHopBytes)
		if rem := size - off; rem < toRead {
			toRead = rem
		}
		n, err := seg.File.ReadAt(hdrBuf[:toRead], off)
		if err != nil && n == 0 {
			return nil, err
		}
		if n < valuelog.HeaderSize {
			break
		}

		if hdrBuf[4] != valuelog.Version {
			return nil, fmt.Errorf("leaf generation plan: invalid value-log version at %s offset=%d", seg.Path, off)
		}
		grouped := hdrBuf[5]&leafGenerationRecordFlagGrouped != 0
		bodyLen := int64(binary.LittleEndian.Uint32(hdrBuf[16:20]))
		if grouped && bodyLen < int64(valuelog.FrameHeaderSize) {
			return nil, fmt.Errorf("leaf generation plan: invalid grouped leaf record body at %s offset=%d", seg.Path, off)
		}
		if bodyLen > size-off-int64(valuelog.HeaderSize) {
			// A hard crash (e.g. SIGKILL) mid-write can leave an unreferenced
			// incomplete record at the tail of a leaf log segment. Accept the
			// clean prefix ONLY when a trusted committed-extent check proves
			// off lies beyond all committed leaf references; otherwise fail
			// closed so sidecar persistence retains the source corruption error.
			if isCommitted != nil {
				committed, checkErr := isCommitted(off, size)
				if isTransientLeafGenerationExtentCheckErr(checkErr) {
					return nil, checkErr
				}
				if checkErr == nil && !committed {
					return idx, nil
				}
			}
			return nil, fmt.Errorf("leaf generation plan: record exceeds file size at %s offset=%d", seg.Path, off)
		}
		if bodyLen > int64(^uint32(0)-uint32(valuelog.HeaderSize-4)) {
			return nil, fmt.Errorf("leaf generation plan: record length overflows uint32 at %s offset=%d", seg.Path, off)
		}

		k8 := uint8(0)
		if grouped {
			if n < leafGenerationFrameHeaderHopBytes {
				return nil, fmt.Errorf("leaf generation plan: short grouped frame header at %s offset=%d", seg.Path, off)
			}
			fh := hdrBuf[valuelog.HeaderSize:leafGenerationFrameHeaderHopBytes]
			if fh[0] != valuelog.FrameVersion || fh[2] == 0 {
				return nil, fmt.Errorf("leaf generation plan: invalid grouped frame header at %s offset=%d", seg.Path, off)
			}
			k8 = fh[2]
			frameHdr := valuelog.FrameHeader{
				Version:  fh[0],
				Flags:    fh[1],
				K:        fh[2],
				Reserved: fh[3],
				DictID:   binary.LittleEndian.Uint64(fh[4:12]),
			}
			if valuelog.IsFastBlockCodecFrameHeader(frameHdr) {
				idx.hasFastBlockCodec = true
			}
		}

		recCRC := binary.LittleEndian.Uint32(hdrBuf[0:4])
		if len(idx.offsets) == 0 {
			idx.firstRecordCRC = recCRC
			idx.firstRecordCRCKnown = true
		}
		idx.lastRecordCRC = recCRC
		idx.lastRecordCRCKnown = true

		recordOff64 := uint64(off + 4)
		expectedLen := uint32(valuelog.HeaderSize-4) + uint32(bodyLen)
		if recordOff64 > uint64(^uint32(0)) || len(idx.highOffsets) > 0 {
			idx.ensureHighOffsetsSlice()
			idx.highOffsets = append(idx.highOffsets, uint32(recordOff64>>32))
		}
		idx.offsets = append(idx.offsets, uint32(recordOff64))
		idx.lengths = append(idx.lengths, expectedLen)
		idx.k8s = append(idx.k8s, k8)

		off += int64(valuelog.HeaderSize) + bodyLen
	}

	if off < size {
		// Trailing partial record header (< valuelog.HeaderSize bytes) at EOF:
		// accept only when proven outside committed leaf extent.
		if isCommitted != nil {
			committed, checkErr := isCommitted(off, size)
			if isTransientLeafGenerationExtentCheckErr(checkErr) {
				return nil, checkErr
			}
			if checkErr == nil && !committed {
				return idx, nil
			}
		}
		return nil, fmt.Errorf("leaf generation plan: truncated header at %s offset=%d", seg.Path, off)
	}
	idx.sealedFileBytes = uint64(size)
	if idHash, idOK := leafGenerationFileIdentityHash(seg.File); idOK {
		idx.fileIdentityHash = idHash
		idx.fileIdentityKnown = true
	}
	return idx, nil
}

func scanLeafGenerationRecordLengthIndexPath(path string, fileID uint32) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationRecordLengthIndexPathWithValidator(path, fileID, nil)
}

func scanLeafGenerationRecordLengthIndexPathWithValidator(path string, fileID uint32, isCommitted func(recordOff, size int64) (bool, error)) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationRecordLengthIndexPathWithContext(context.Background(), path, fileID, isCommitted)
}

func scanLeafGenerationRecordLengthIndexPathWithContext(ctx context.Context, path string, fileID uint32, isCommitted func(recordOff, size int64) (bool, error)) (*leafGenerationRecordLengthIndex, error) {
	if path == "" {
		return &leafGenerationRecordLengthIndex{}, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return scanLeafGenerationRecordLengthIndexWithContext(ctx, &valuelog.File{ID: fileID, Path: path, File: f}, isCommitted)
}

func scanLeafGenerationRecordLengthIndex(seg *valuelog.File) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationRecordLengthIndexWithContext(context.Background(), seg, nil)
}

func scanLeafGenerationRecordLengthIndexWithValidator(seg *valuelog.File, isCommitted func(recordOff, size int64) (bool, error)) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationRecordLengthIndexWithContext(context.Background(), seg, isCommitted)
}

func scanLeafGenerationRecordLengthIndexWithContext(ctx context.Context, seg *valuelog.File, isCommitted func(recordOff, size int64) (bool, error)) (*leafGenerationRecordLengthIndex, error) {
	return scanLeafGenerationFrameIndexRecordInternal(ctx, seg, isCommitted, false)
}
