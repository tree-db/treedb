package node

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
)

const (
	TwigMetaMagic     uint32 = 0x54574947 // "TWIG"
	TwigMetaVersion   uint16 = 2
	TwigMetaKindDesc  uint16 = 0
	TwigMetaKindBloom uint16 = 1

	TwigMetaRunCount  = 4
	TwigMaxRun0Pages  = 132
	TwigMaxMinorPages = 16
	TwigMaxTotalDescs = TwigMaxRun0Pages + 3*TwigMaxMinorPages // 180
	TwigDeltaDescSize = page.LogRecordRefSize + 4              // 18 + 2 + 2 = 22

	// Page 1 (TwigMetaKindDesc): header + 180 delta-page descriptors.
	twigMetaHeaderOff  = page.PageHeaderSize                    // 16
	twigMetaHeaderSize = 48                                     // [16..64)
	twigMetaBloomIDOff = twigMetaHeaderOff + 32                 // [48..56) uint64 bloomPageID
	twigMetaDescsOff   = twigMetaHeaderOff + twigMetaHeaderSize // 64
	twigMetaDescsSize  = TwigMaxTotalDescs * TwigDeltaDescSize  // 3960 -> [64..4024), 72 B reserved

	// Page 2 (TwigMetaKindBloom): header + 4-run Bloom filters.
	twigBloomHeaderOff  = page.PageHeaderSize // 16
	twigBloomHeaderSize = 32                  // [16..48)
	twigBloom0Bytes     = 2512                // 20,096 bits (<0.15% FPR @ 1,500 keys, 0.29% @ 1,650 keys)
	twigBloomMinorBytes = 512                 // 4,096 bits each (<0.03% FPR @ 250 keys)
	twigBloomK          = 9

	twigBloom0Off = twigBloomHeaderOff + twigBloomHeaderSize // 48 -> [48..2560)
	twigBloom1Off = twigBloom0Off + twigBloom0Bytes          // 2560 -> [2560..3072)
	twigBloom2Off = twigBloom1Off + twigBloomMinorBytes      // 3072 -> [3072..3584)
	twigBloom3Off = twigBloom2Off + twigBloomMinorBytes      // 3584 -> [3584..4096)
)

var (
	twigRunSlotBase   = [TwigMetaRunCount]int{0, TwigMaxRun0Pages, TwigMaxRun0Pages + TwigMaxMinorPages, TwigMaxRun0Pages + 2*TwigMaxMinorPages}
	twigRunSlotMax    = [TwigMetaRunCount]int{TwigMaxRun0Pages, TwigMaxMinorPages, TwigMaxMinorPages, TwigMaxMinorPages}
	twigBloomOffs     = [TwigMetaRunCount]int{twigBloom0Off, twigBloom1Off, twigBloom2Off, twigBloom3Off}
	twigBloomByteLens = [TwigMetaRunCount]int{twigBloom0Bytes, twigBloomMinorBytes, twigBloomMinorBytes, twigBloomMinorBytes}
)

// TwigRunMaxPages returns the maximum number of delta pages allowed in run r (0..3).
func TwigRunMaxPages(r int) int {
	if r < 0 || r >= TwigMetaRunCount {
		return 0
	}
	return twigRunSlotMax[r]
}

// TwigDeltaPageDesc describes one 4 KiB delta leaf page in leaf_vlog attached
// to a dirty height-1 twig.
type TwigDeltaPageDesc struct {
	Ptr        page.LeafLogPtr
	FirstChild uint16
	LastChild  uint16
}

// TwigBloomHash computes a fast, deterministic 64-bit hash with strong
// avalanche for TwigMeta Bloom filters.
func TwigBloomHash(key []byte) uint64 {
	const (
		m1 uint64 = 0x9e3779b97f4a7c15
		m2 uint64 = 0xbf58476d1ce4e5b9
		m3 uint64 = 0x94d049bb133111eb
	)
	n := len(key)
	h := m1 ^ uint64(n)*m2
	i := 0
	for i+8 <= n {
		w := binary.LittleEndian.Uint64(key[i : i+8])
		h ^= w * m2
		h = bits.RotateLeft64(h, 27)*m1 + m3
		i += 8
	}
	if i+4 <= n {
		w := uint64(binary.LittleEndian.Uint32(key[i : i+4]))
		h ^= w * m2
		h = bits.RotateLeft64(h, 23)*m1 + m3
		i += 4
	}
	for ; i < n; i++ {
		h ^= uint64(key[i]) * m3
		h = bits.RotateLeft64(h, 11) * m1
	}
	// SplitMix64 finalizer for full bit dispersion.
	h ^= h >> 30
	h *= m2
	h ^= h >> 27
	h *= m3
	h ^= h >> 31
	return h
}

func twigBloomAdd(bloom []byte, h uint64) {
	mBits := uint32(len(bloom) * 8)
	bit := uint32(h) % mBits
	step := uint32(h>>32)%(mBits-1) + 1
	for k := 0; k < twigBloomK; k++ {
		bloom[bit>>3] |= 1 << (bit & 7)
		bit += step
		if bit >= mBits {
			bit -= mBits
		}
	}
}

func twigBloomMayContain(bloom []byte, h uint64) bool {
	mBits := uint32(len(bloom) * 8)
	bit := uint32(h) % mBits
	step := uint32(h>>32)%(mBits-1) + 1
	for k := 0; k < twigBloomK; k++ {
		if bloom[bit>>3]&(1<<(bit&7)) == 0 {
			return false
		}
		bit += step
		if bit >= mBits {
			bit -= mBits
		}
	}
	return true
}

// TwigMetaPageKind validates a TwigMeta/TwigBloom page header and returns its
// kind (TwigMetaKindDesc or TwigMetaKindBloom).
func TwigMetaPageKind(data []byte) (uint16, error) {
	if len(data) != page.PageSize {
		return 0, ErrCorruptedNode
	}
	flags := getUint16At(data, 12)
	if page.PageType(flags&pageTypeMask) != page.PageTypeInternal || flags&internalTwigMetaPageFlag == 0 {
		return 0, ErrInvalidType
	}
	if getUint32LEAt(data, twigMetaHeaderOff) != TwigMetaMagic {
		return 0, ErrCorruptedNode
	}
	if getUint16At(data, twigMetaHeaderOff+4) != TwigMetaVersion {
		return 0, ErrCorruptedNode
	}
	kind := getUint16At(data, twigMetaHeaderOff+6)
	if kind != TwigMetaKindDesc && kind != TwigMetaKindBloom {
		return 0, ErrCorruptedNode
	}
	return kind, nil
}

// TwigMetaView is a zero-allocation read-only view over a 4096 B TwigMeta
// descriptor page and its optional paired 4096 B TwigBloom page.
type TwigMetaView struct {
	data        []byte
	bloomData   []byte
	bloomPageID uint64
	runPages    [TwigMetaRunCount]uint16
	runKeys     [TwigMetaRunCount]uint32
}

// ParseTwigMetaView validates and wraps a 4096 B TwigMeta descriptor page.
// BloomMayContain conservatively returns true until AttachBloom or
// ParseTwigMetaWithBloomView supplies the paired TwigBloom page.
func ParseTwigMetaView(data []byte) (TwigMetaView, error) {
	kind, err := TwigMetaPageKind(data)
	if err != nil {
		return TwigMetaView{}, err
	}
	if kind != TwigMetaKindDesc {
		return TwigMetaView{}, ErrInvalidType
	}
	var v TwigMetaView
	v.data = data
	v.bloomPageID = getUint64LEAt(data, twigMetaBloomIDOff)
	for r := 0; r < TwigMetaRunCount; r++ {
		p := getUint16At(data, twigMetaHeaderOff+8+r*2)
		if int(p) > twigRunSlotMax[r] {
			return TwigMetaView{}, ErrCorruptedNode
		}
		v.runPages[r] = p
		v.runKeys[r] = getUint32LEAt(data, twigMetaHeaderOff+16+r*4)
	}
	return v, nil
}

// ParseTwigMetaWithBloomView validates both the descriptor page and its paired
// TwigBloom page and returns a combined zero-allocation view.
func ParseTwigMetaWithBloomView(metaData, bloomData []byte) (TwigMetaView, error) {
	v, err := ParseTwigMetaView(metaData)
	if err != nil {
		return TwigMetaView{}, err
	}
	if err := v.AttachBloom(bloomData); err != nil {
		return TwigMetaView{}, err
	}
	return v, nil
}

// AttachBloom validates bloomData as a TwigBloom page and binds it to v.
func (v *TwigMetaView) AttachBloom(bloomData []byte) error {
	kind, err := TwigMetaPageKind(bloomData)
	if err != nil {
		return err
	}
	if kind != TwigMetaKindBloom {
		return ErrInvalidType
	}
	v.bloomData = bloomData
	return nil
}

func (v TwigMetaView) BloomPageID() uint64 {
	return v.bloomPageID
}

func (v TwigMetaView) HasBloom() bool {
	return len(v.bloomData) == page.PageSize
}

func (v TwigMetaView) RunPages(r int) int {
	if r < 0 || r >= TwigMetaRunCount {
		return 0
	}
	return int(v.runPages[r])
}

func (v TwigMetaView) RunKeys(r int) uint32 {
	if r < 0 || r >= TwigMetaRunCount {
		return 0
	}
	return v.runKeys[r]
}

func (v TwigMetaView) TotalKeys() uint32 {
	return v.runKeys[0] + v.runKeys[1] + v.runKeys[2] + v.runKeys[3]
}

func (v TwigMetaView) TotalPages() int {
	return int(v.runPages[0]) + int(v.runPages[1]) + int(v.runPages[2]) + int(v.runPages[3])
}

func (v TwigMetaView) Desc(r, idx int) TwigDeltaPageDesc {
	slot := twigRunSlotBase[r] + idx
	off := twigMetaDescsOff + slot*TwigDeltaDescSize
	return TwigDeltaPageDesc{
		Ptr:        page.DecodeLogRecordRef(v.data[off : off+page.LogRecordRefSize]),
		FirstChild: getUint16At(v.data, off+page.LogRecordRefSize),
		LastChild:  getUint16At(v.data, off+page.LogRecordRefSize+2),
	}
}

func (v TwigMetaView) descChildBounds(r, idx int) (firstChild, lastChild uint16) {
	slot := twigRunSlotBase[r] + idx
	off := twigMetaDescsOff + slot*TwigDeltaDescSize + page.LogRecordRefSize
	return getUint16At(v.data, off), getUint16At(v.data, off+2)
}

func (v TwigMetaView) BloomMayContain(r int, h uint64) bool {
	if r < 0 || r >= TwigMetaRunCount || v.runPages[r] == 0 {
		return false
	}
	if len(v.bloomData) != page.PageSize {
		return true
	}
	off := twigBloomOffs[r]
	return twigBloomMayContain(v.bloomData[off:off+twigBloomByteLens[r]], h)
}

// FindChildRange returns the half-open index range [lo, hi) within run r of all
// delta pages whose child span [FirstChild, LastChild] contains childIdx.
func (v TwigMetaView) FindChildRange(r int, childIdx uint16) (lo, hi int) {
	n := int(v.runPages[r])
	if n == 0 {
		return 0, 0
	}
	// Lower bound: first p with LastChild >= childIdx.
	l, h := 0, n
	for l < h {
		mid := int(uint(l+h) >> 1)
		_, lastC := v.descChildBounds(r, mid)
		if lastC < childIdx {
			l = mid + 1
		} else {
			h = mid
		}
	}
	lo = l
	// Upper bound: first p >= lo with FirstChild > childIdx.
	h = n
	for l < h {
		mid := int(uint(l+h) >> 1)
		firstC, _ := v.descChildBounds(r, mid)
		if firstC <= childIdx {
			l = mid + 1
		} else {
			h = mid
		}
	}
	hi = l
	return lo, hi
}

// FindFirstPageAtOrAfterChild returns the first page index p in run r whose
// LastChild >= childIdx (or RunPages(r) if none).
func (v TwigMetaView) FindFirstPageAtOrAfterChild(r int, childIdx uint16) int {
	n := int(v.runPages[r])
	l, h := 0, n
	for l < h {
		mid := int(uint(l+h) >> 1)
		_, lastC := v.descChildBounds(r, mid)
		if lastC < childIdx {
			l = mid + 1
		} else {
			h = mid
		}
	}
	return l
}

// FindLastPageAtOrBeforeChild returns the last page index p in run r whose
// FirstChild <= childIdx (or -1 if none).
func (v TwigMetaView) FindLastPageAtOrBeforeChild(r int, childIdx uint16) int {
	n := int(v.runPages[r])
	l, h := 0, n
	for l < h {
		mid := int(uint(l+h) >> 1)
		firstC, _ := v.descChildBounds(r, mid)
		if firstC <= childIdx {
			l = mid + 1
		} else {
			h = mid
		}
	}
	return l - 1
}

// TwigMetaData is the mutable in-memory representation used when constructing
// or updating a paired TwigMeta + TwigBloom page pair.
type TwigMetaData struct {
	RunPages [TwigMetaRunCount]uint16
	RunKeys  [TwigMetaRunCount]uint32
	Descs    [TwigMaxTotalDescs]TwigDeltaPageDesc
	Bloom0   [twigBloom0Bytes]byte
	Bloom1   [twigBloomMinorBytes]byte
	Bloom2   [twigBloomMinorBytes]byte
	Bloom3   [twigBloomMinorBytes]byte
}

func (m *TwigMetaData) bloomSlice(r int) []byte {
	switch r {
	case 0:
		return m.Bloom0[:]
	case 1:
		return m.Bloom1[:]
	case 2:
		return m.Bloom2[:]
	case 3:
		return m.Bloom3[:]
	default:
		return nil
	}
}

// LoadFromView populates m from an existing parsed TwigMetaView (including its
// attached TwigBloom page). Returns ErrCorruptedNode if any non-empty run is
// missing its bloomData.
func (m *TwigMetaData) LoadFromView(v TwigMetaView) error {
	*m = TwigMetaData{}
	for r := 0; r < TwigMetaRunCount; r++ {
		m.RunPages[r] = v.runPages[r]
		m.RunKeys[r] = v.runKeys[r]
		base := twigRunSlotBase[r]
		for i := 0; i < int(v.runPages[r]); i++ {
			m.Descs[base+i] = v.Desc(r, i)
		}
		if v.runPages[r] > 0 {
			if len(v.bloomData) != page.PageSize {
				return ErrCorruptedNode
			}
			off := twigBloomOffs[r]
			copy(m.bloomSlice(r), v.bloomData[off:off+twigBloomByteLens[r]])
		}
	}
	return nil
}

func (m *TwigMetaData) TotalKeys() uint32 {
	return m.RunKeys[0] + m.RunKeys[1] + m.RunKeys[2] + m.RunKeys[3]
}

func (m *TwigMetaData) ClearRun(r int) {
	if r < 0 || r >= TwigMetaRunCount {
		return
	}
	base := twigRunSlotBase[r]
	maxN := twigRunSlotMax[r]
	clear(m.Descs[base : base+maxN])
	clear(m.bloomSlice(r))
	m.RunPages[r] = 0
	m.RunKeys[r] = 0
}

func (m *TwigMetaData) AddRunDesc(r int, desc TwigDeltaPageDesc) error {
	if r < 0 || r >= TwigMetaRunCount {
		return ErrInvalidType
	}
	cur := int(m.RunPages[r])
	if cur >= twigRunSlotMax[r] {
		return ErrNodeFull
	}
	m.Descs[twigRunSlotBase[r]+cur] = desc
	m.RunPages[r] = uint16(cur + 1)
	return nil
}

func (m *TwigMetaData) AddBloomHash(r int, h uint64) {
	if r < 0 || r >= TwigMetaRunCount {
		return
	}
	twigBloomAdd(m.bloomSlice(r), h)
}

func (m *TwigMetaData) RunDescSlice(r int) []TwigDeltaPageDesc {
	if r < 0 || r >= TwigMetaRunCount {
		return nil
	}
	base := twigRunSlotBase[r]
	return m.Descs[base : base+int(m.RunPages[r])]
}

// EncodeInto writes m into metaDst (Page 1: descriptors) and bloomDst (Page 2:
// 4-run Bloom filters), both page.PageSize bytes, with valid checksums.
func (m *TwigMetaData) EncodeInto(metaDst []byte, metaPageID uint64, bloomDst []byte, bloomPageID uint64) error {
	if len(metaDst) != page.PageSize || len(bloomDst) != page.PageSize || metaPageID == 0 || bloomPageID == 0 {
		return ErrCorruptedNode
	}
	flags := uint16(page.PageTypeInternal) | internalLeafLogRefsFlag | internalTwigMetaPageFlag

	// Page 1: TwigMetaKindDesc
	clear(metaDst)
	putUint64At(metaDst, 0, metaPageID)
	putUint16At(metaDst, 12, flags)
	putUint16At(metaDst, 14, 0) // Count = 0
	putUint32At(metaDst, twigMetaHeaderOff, TwigMetaMagic)
	putUint16At(metaDst, twigMetaHeaderOff+4, TwigMetaVersion)
	putUint16At(metaDst, twigMetaHeaderOff+6, TwigMetaKindDesc)
	putUint64At(metaDst, twigMetaBloomIDOff, bloomPageID)

	// Page 2: TwigMetaKindBloom
	clear(bloomDst)
	putUint64At(bloomDst, 0, bloomPageID)
	putUint16At(bloomDst, 12, flags)
	putUint16At(bloomDst, 14, 0) // Count = 0
	putUint32At(bloomDst, twigBloomHeaderOff, TwigMetaMagic)
	putUint16At(bloomDst, twigBloomHeaderOff+4, TwigMetaVersion)
	putUint16At(bloomDst, twigBloomHeaderOff+6, TwigMetaKindBloom)

	for r := 0; r < TwigMetaRunCount; r++ {
		if int(m.RunPages[r]) > twigRunSlotMax[r] {
			return ErrCorruptedNode
		}
		putUint16At(metaDst, twigMetaHeaderOff+8+r*2, m.RunPages[r])
		putUint32At(metaDst, twigMetaHeaderOff+16+r*4, m.RunKeys[r])
		base := twigRunSlotBase[r]
		for i := 0; i < int(m.RunPages[r]); i++ {
			off := twigMetaDescsOff + (base+i)*TwigDeltaDescSize
			d := m.Descs[base+i]
			page.EncodeLogRecordRef(metaDst[off:off+page.LogRecordRefSize], d.Ptr)
			putUint16At(metaDst, off+page.LogRecordRefSize, d.FirstChild)
			putUint16At(metaDst, off+page.LogRecordRefSize+2, d.LastChild)
		}
		if m.RunPages[r] > 0 {
			off := twigBloomOffs[r]
			copy(bloomDst[off:off+twigBloomByteLens[r]], m.bloomSlice(r))
		}
	}
	page.UpdateChecksum(metaDst)
	page.UpdateChecksum(bloomDst)
	return nil
}

// RewriteTwigMetaPageIDs updates the page ID and paired TwigBloom page ID on a
// 4096 B TwigMeta descriptor page buffer and recomputes its checksum.
func RewriteTwigMetaPageIDs(metaBuf []byte, newMetaPageID, newBloomPageID uint64) error {
	if newMetaPageID == 0 || newBloomPageID == 0 {
		return ErrCorruptedNode
	}
	if _, err := ParseTwigMetaView(metaBuf); err != nil {
		return err
	}
	putUint64At(metaBuf, 0, newMetaPageID)
	putUint64At(metaBuf, twigMetaBloomIDOff, newBloomPageID)
	page.UpdateChecksum(metaBuf)
	return nil
}

// CopyInternalWithTwigMeta performs a fast COW copy of height-1 leaf-log twig
// src into dst with newPageID and twigMetaPageID without re-encoding prefix
// entries. Returns ok=false if src lacks 8 bytes of slack (clean->dirty
// transition on a full page or non-prefix clean page) so the caller can fall
// back to a Builder rebuild or direct apply.
func CopyInternalWithTwigMeta(dst []byte, src *Node, newPageID, twigMetaPageID uint64) (bool, error) {
	if src == nil || len(dst) != page.PageSize || len(src.data) != page.PageSize || twigMetaPageID == 0 {
		return false, ErrCorruptedNode
	}
	if src.Type() != page.PageTypeInternal || !src.InternalLeafLogRefsEnabled() || src.IsTwigMetaPage() {
		return false, ErrInvalidType
	}
	if src.HasInternalTwigMeta() {
		copy(dst, src.data)
		putUint64At(dst, 0, newPageID)
		if src.internalPrefixCompressed() {
			putUint64At(dst, len(dst)-internalPrefixFooterTailSize-8, twigMetaPageID)
		} else {
			putUint64At(dst, len(dst)-8, twigMetaPageID)
		}
		page.UpdateChecksum(dst)
		return true, nil
	}
	if !src.internalPrefixCompressed() {
		return false, nil
	}
	m, err := src.parseInternalPrefixMeta()
	if err != nil {
		return false, err
	}
	if m.metaStart-m.streamEnd < 8 {
		return false, nil
	}
	tailPos := len(dst) - internalPrefixFooterTailSize
	copy(dst[:m.streamEnd], src.data[:m.streamEnd])
	clear(dst[m.streamEnd : m.metaStart-8])
	if m.metaSize > 0 {
		copy(dst[m.metaStart-8:tailPos-8], src.data[m.metaStart:tailPos])
	}
	putUint64At(dst, tailPos-8, twigMetaPageID)
	copy(dst[tailPos:], src.data[tailPos:])
	putUint64At(dst, 0, newPageID)
	flags := getUint16At(dst, 12) | internalTwigDeltaFlag
	putUint16At(dst, 12, flags)
	page.UpdateChecksum(dst)
	return true, nil
}

func (n *Node) walkTwigMetaChildrenBatch(stack *[]uint64, visitBatch func([]page.LeafLogPtr) error) error {
	kind, err := TwigMetaPageKind(n.data)
	if err != nil {
		return err
	}
	if kind == TwigMetaKindBloom {
		return nil
	}
	v, err := ParseTwigMetaView(n.data)
	if err != nil {
		return err
	}
	if stack != nil && v.bloomPageID != 0 {
		*stack = append(*stack, v.bloomPageID)
	}
	if visitBatch == nil {
		return nil
	}
	batch := internalLeafLogBatchPool.Get().(*[internalLeafLogWalkBatchStride]page.LeafLogPtr)
	defer internalLeafLogBatchPool.Put(batch)
	batchLen := 0
	for r := 0; r < TwigMetaRunCount; r++ {
		cnt := v.RunPages(r)
		for i := 0; i < cnt; i++ {
			batch[batchLen] = v.Desc(r, i).Ptr
			batchLen++
			if batchLen == internalLeafLogWalkBatchStride {
				if err := visitBatch(batch[:]); err != nil {
					return err
				}
				batchLen = 0
			}
		}
	}
	if batchLen > 0 {
		return visitBatch(batch[:batchLen])
	}
	return nil
}

func (n *Node) forEachTwigMetaLeafLogFileID(fn func(uint32) error) error {
	kind, err := TwigMetaPageKind(n.data)
	if err != nil {
		return err
	}
	if kind == TwigMetaKindBloom {
		return nil
	}
	v, err := ParseTwigMetaView(n.data)
	if err != nil {
		return err
	}
	if fn == nil {
		return nil
	}
	var lastFileID uint32
	hasLast := false
	for r := 0; r < TwigMetaRunCount; r++ {
		cnt := v.RunPages(r)
		for i := 0; i < cnt; i++ {
			fid := v.Desc(r, i).Ptr.FileID
			if !hasLast || fid != lastFileID {
				lastFileID = fid
				hasLast = true
				if err := fn(fid); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// DefaultTwigMetaCacheMaxEntries caps the pinned [TwigMeta, TwigBloom] cache
// at 8,192 dirty twigs (~64 MiB), matching RocksDB/Pebble pinned L0 metadata
// and filter blocks while bounding worst-case memory strictly.
const DefaultTwigMetaCacheMaxEntries = 8192

const twigMetaCacheShardCount = 64

// TwigMetaCacheEntry holds an immutable copy of a paired [TwigMeta, TwigBloom]
// 8 KiB page pair pinned in memory.
type TwigMetaCacheEntry struct {
	MetaPageID  uint64
	BloomPageID uint64
	Meta        [page.PageSize]byte
	Bloom       [page.PageSize]byte
}

type twigMetaCacheShard struct {
	mu      sync.RWMutex
	entries map[uint64]*TwigMetaCacheEntry
}

// TwigMetaCache is a bounded, sharded, concurrency-safe pin cache for dirty
// twig [TwigMeta, TwigBloom] page pairs. On clean databases it allocates no
// entry maps.
type TwigMetaCache struct {
	maxPerShard int
	count       atomic.Int64
	shards      [twigMetaCacheShardCount]twigMetaCacheShard
}

// NewTwigMetaCache creates a bounded TwigMetaCache. maxEntries <= 0 uses
// DefaultTwigMetaCacheMaxEntries.
func NewTwigMetaCache(maxEntries int) *TwigMetaCache {
	if maxEntries <= 0 {
		maxEntries = DefaultTwigMetaCacheMaxEntries
	}
	perShard := (maxEntries + twigMetaCacheShardCount - 1) / twigMetaCacheShardCount
	if perShard < 1 {
		perShard = 1
	}
	return &TwigMetaCache{maxPerShard: perShard}
}

func (c *TwigMetaCache) shardFor(metaPageID uint64) *twigMetaCacheShard {
	// Mix page ID bits so sequential or strided page IDs spread evenly.
	h := metaPageID ^ (metaPageID >> 7) ^ (metaPageID >> 14)
	return &c.shards[h&(twigMetaCacheShardCount-1)]
}

// Get returns the immutable cached [TwigMeta, TwigBloom] pair for metaPageID.
func (c *TwigMetaCache) Get(metaPageID uint64) (*TwigMetaCacheEntry, bool) {
	if c == nil || metaPageID == 0 || c.count.Load() == 0 {
		return nil, false
	}
	s := c.shardFor(metaPageID)
	s.mu.RLock()
	e := s.entries[metaPageID]
	s.mu.RUnlock()
	if e == nil {
		return nil, false
	}
	return e, true
}

// Put pins a copy of [metaData, bloomData] under metaPageID.
func (c *TwigMetaCache) Put(metaPageID, bloomPageID uint64, metaData, bloomData []byte) {
	if c == nil || metaPageID == 0 || len(metaData) != page.PageSize || len(bloomData) != page.PageSize {
		return
	}
	entry := &TwigMetaCacheEntry{
		MetaPageID:  metaPageID,
		BloomPageID: bloomPageID,
	}
	copy(entry.Meta[:], metaData)
	copy(entry.Bloom[:], bloomData)

	s := c.shardFor(metaPageID)
	s.mu.Lock()
	if s.entries == nil {
		s.entries = make(map[uint64]*TwigMetaCacheEntry)
	}
	_, existed := s.entries[metaPageID]
	if !existed && len(s.entries) >= c.maxPerShard {
		for k := range s.entries {
			delete(s.entries, k)
			c.count.Add(-1)
			break
		}
	}
	s.entries[metaPageID] = entry
	if !existed {
		c.count.Add(1)
	}
	s.mu.Unlock()
}

// Delete removes metaPageID from the cache.
func (c *TwigMetaCache) Delete(metaPageID uint64) {
	if c == nil || metaPageID == 0 || c.count.Load() == 0 {
		return
	}
	s := c.shardFor(metaPageID)
	s.mu.Lock()
	if _, ok := s.entries[metaPageID]; ok {
		delete(s.entries, metaPageID)
		c.count.Add(-1)
	}
	s.mu.Unlock()
}

// Len returns the approximate number of cached dirty twig pairs.
func (c *TwigMetaCache) Len() int {
	if c == nil {
		return 0
	}
	n := c.count.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

// MaxEntries returns the configured capacity of the cache.
func (c *TwigMetaCache) MaxEntries() int {
	if c == nil {
		return 0
	}
	return c.maxPerShard * twigMetaCacheShardCount
}
