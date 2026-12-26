package node

import (
	"bytes"
	"encoding/binary"

	"treedb.dev/engine/page"
)

type internalBaseDeltaMeta struct {
	low         []byte
	high        []byte
	prefix      []byte
	baseChildID uint64
	footerStart int
	tailStart   int
}

func internalBaseDeltaSearchHeader(data []byte, count uint16) (prefixStart, prefixLen, footerStart int, baseChildID uint64, err error) {
	if len(data) < NodeHeaderSize+internalBaseDeltaFooterTailSize {
		return 0, 0, 0, 0, ErrCorruptedNode
	}
	tailStart := len(data) - internalBaseDeltaFooterTailSize
	_ = data[tailStart+13]
	lowLen := int(getUint16At(data, tailStart))
	highLen := int(getUint16At(data, tailStart+2))
	prefixLen = int(getUint16At(data, tailStart+4))

	payloadLen := lowLen + highLen + prefixLen
	if payloadLen > tailStart {
		return 0, 0, 0, 0, ErrCorruptedNode
	}
	footerStart = tailStart - payloadLen
	dirEnd := NodeHeaderSize + int(count)*DirectoryEntrySize
	if footerStart < dirEnd {
		return 0, 0, 0, 0, ErrCorruptedNode
	}
	prefixStart = tailStart - prefixLen
	baseChildID = getUint64LEAt(data, tailStart+6)
	return prefixStart, prefixLen, footerStart, baseChildID, nil
}

func internalBaseDeltaChildIDAtPtrRaw(body []byte, baseChildID uint64, ptr int, deltaWidth int, entryHeader int) (uint64, error) {
	if ptr < NodeHeaderSize || ptr+entryHeader > len(body) {
		return 0, ErrCorruptedNode
	}
	deltaStart := ptr + 2
	if deltaWidth == 2 {
		return baseChildID + uint64(getUint16At(body, deltaStart)), nil
	}
	return baseChildID + uint64(getUint32LEAt(body, deltaStart)), nil
}

func internalBaseDeltaChildIDAtIndexRaw(body []byte, count uint16, baseChildID uint64, idx int, deltaWidth int, entryHeader int) (uint64, error) {
	if idx < 0 || idx >= int(count) {
		return 0, ErrCorruptedNode
	}
	ptr := int(getUint16At(body, NodeHeaderSize+idx*DirectoryEntrySize))
	return internalBaseDeltaChildIDAtPtrRaw(body, baseChildID, ptr, deltaWidth, entryHeader)
}

func (n *Node) internalBaseDeltaMeta() (internalBaseDeltaMeta, error) {
	flags := n.rawFlags()
	if n.internalMetaValid && n.internalMetaCount == n.Count() && n.internalMetaFlags == flags {
		return n.internalMeta, nil
	}

	if len(n.data) < NodeHeaderSize {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}
	tailStart := len(n.data) - internalBaseDeltaFooterTailSize
	if tailStart < NodeHeaderSize {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}

	lowLen := int(getUint16At(n.data, tailStart))
	highLen := int(getUint16At(n.data, tailStart+2))
	prefixLen := int(getUint16At(n.data, tailStart+4))
	if lowLen < 0 || highLen < 0 || prefixLen < 0 {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}

	payloadLen := lowLen + highLen + prefixLen
	if payloadLen > tailStart {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}
	footerStart := tailStart - payloadLen
	dirEnd := NodeHeaderSize + int(n.Count())*DirectoryEntrySize
	if footerStart < dirEnd {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}

	payloadPos := footerStart
	lowEnd := payloadPos + lowLen
	highEnd := lowEnd + highLen
	prefixEnd := highEnd + prefixLen
	if lowEnd > len(n.data) || highEnd > len(n.data) || prefixEnd > len(n.data) {
		return internalBaseDeltaMeta{}, ErrCorruptedNode
	}

	meta := internalBaseDeltaMeta{
		low:         n.data[payloadPos:lowEnd],
		high:        n.data[lowEnd:highEnd],
		prefix:      n.data[highEnd:prefixEnd],
		baseChildID: binary.LittleEndian.Uint64(n.data[tailStart+6 : tailStart+14]),
		footerStart: footerStart,
		tailStart:   tailStart,
	}
	n.internalMeta = meta
	n.internalMetaCount = n.Count()
	n.internalMetaFlags = flags
	n.internalMetaValid = true
	return meta, nil
}

func (n *Node) internalBaseDeltaFooter() (prefix []byte, baseChildID uint64, footerStart int, err error) {
	meta, err := n.internalBaseDeltaMeta()
	if err != nil {
		return nil, 0, 0, err
	}
	return meta.prefix, meta.baseChildID, meta.footerStart, nil
}

func comparePrefixedKey(prefix, suffix, key []byte) int {
	if len(prefix) == 0 {
		return compareInternalSuffix(suffix, key)
	}
	if len(key) < len(prefix) {
		cmp := bytes.Compare(prefix[:len(key)], key)
		if cmp != 0 {
			return cmp
		}
		// key is a strict prefix of the entry key (entry is longer).
		return 1
	}
	cmp := bytes.Compare(prefix, key[:len(prefix)])
	if cmp != 0 {
		return cmp
	}
	return compareInternalSuffix(suffix, key[len(prefix):])
}

func compareInternalSuffix(suffix, keySuffix []byte) int {
	return bytes.Compare(suffix, keySuffix)
}

func compareInternalSuffixAt(data []byte, suffixStart int, suffixLen int, keySuffix []byte) int {
	if suffixLen == len(keySuffix) {
		switch suffixLen {
		case 1:
			a := data[suffixStart]
			b := keySuffix[0]
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		case 2:
			a := binary.BigEndian.Uint16(data[suffixStart : suffixStart+2])
			b := binary.BigEndian.Uint16(keySuffix)
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		case 4:
			a := binary.BigEndian.Uint32(data[suffixStart : suffixStart+4])
			b := binary.BigEndian.Uint32(keySuffix)
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		case 8:
			a := binary.BigEndian.Uint64(data[suffixStart : suffixStart+8])
			b := binary.BigEndian.Uint64(keySuffix)
			if a < b {
				return -1
			}
			if a > b {
				return 1
			}
			return 0
		}
	}
	return bytes.Compare(data[suffixStart:suffixStart+suffixLen], keySuffix)
}

// InternalEntry represents a parsed entry from an Internal Node.
type InternalEntry struct {
	Key         []byte
	ChildPageID uint64
	ChildRef    page.ChildRef
}

func (n *Node) internalBaseDeltaEntryWidths() (deltaWidth int, entryHeader int) {
	if n.internalBaseDeltaU16() {
		return 2, 4
	}
	return 4, 6
}

func (n *Node) internalPlainEntryHeaderSize() int {
	if n.internalLeafLogRefs() {
		return internalLeafLogRefHeaderSize
	}
	return 10
}

func (n *Node) internalBaseDeltaChildIDAtIndex(meta internalBaseDeltaMeta, idx int, deltaWidth int, entryHeader int) (uint64, error) {
	if idx < 0 || idx >= int(n.Count()) {
		return 0, ErrCorruptedNode
	}
	dirOff := NodeHeaderSize + idx*DirectoryEntrySize
	if dirOff+2 > len(n.data) {
		return 0, ErrCorruptedNode
	}
	ptr := int(getUint16At(n.data, dirOff))
	return n.internalBaseDeltaChildIDAtPtr(meta, ptr, deltaWidth, entryHeader)
}

func (n *Node) internalBaseDeltaChildIDAtPtr(meta internalBaseDeltaMeta, ptr int, deltaWidth int, entryHeader int) (uint64, error) {
	if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
		return 0, ErrCorruptedNode
	}
	deltaStart := ptr + 2
	var delta uint64
	if deltaWidth == 2 {
		delta = uint64(getUint16At(n.data, deltaStart))
	} else {
		delta = uint64(binary.LittleEndian.Uint32(n.data[deltaStart : deltaStart+4]))
	}
	return meta.baseChildID + delta, nil
}

// GetInternalChildID returns only the child page ID at the given index.
func (n *Node) GetInternalChildID(index uint16) (uint64, error) {
	ref, err := n.GetInternalChildRef(index)
	if err != nil {
		return 0, err
	}
	if ref.Kind != page.ChildRefPage {
		return 0, ErrInvalidType
	}
	return ref.Page, nil
}

func (n *Node) GetInternalChildRef(index uint16) (page.ChildRef, error) {
	if n.internalPrefixCompressed() {
		return n.getInternalPrefixChildRef(index)
	}
	if n.internalLeafLogRefs() {
		offset, err := n.getOffset(index)
		if err != nil {
			return page.ChildRef{}, err
		}
		ptr := int(offset)
		if ptr+internalLeafLogRefHeaderSize > len(n.data) {
			return page.ChildRef{}, ErrCorruptedNode
		}
		return page.LeafLogChildRef(page.DecodeLogRecordRef(n.data[ptr+2 : ptr+2+page.LogRecordRefSize])), nil
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return page.ChildRef{}, err
		}
		offset, err := n.getOffset(index)
		if err != nil {
			return page.ChildRef{}, err
		}
		ptr := int(offset)
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
			return page.ChildRef{}, ErrCorruptedNode
		}
		deltaStart := ptr + 2
		var delta uint64
		if deltaWidth == 2 {
			delta = uint64(getUint16At(n.data, deltaStart))
		} else {
			delta = uint64(binary.LittleEndian.Uint32(n.data[deltaStart : deltaStart+4]))
		}
		return page.PageChildRef(meta.baseChildID + delta), nil
	}

	offset, err := n.getOffset(index)
	if err != nil {
		return page.ChildRef{}, err
	}

	ptr := int(offset)
	// Layout: KeyLen(2) | ChildPageID(8)
	if ptr+10 > len(n.data) {
		return page.ChildRef{}, ErrCorruptedNode
	}

	return page.PageChildRef(binary.LittleEndian.Uint64(n.data[ptr+2 : ptr+10])), nil
}

func (n *Node) WalkInternalChildren(stack *[]uint64, visit func(page.LeafLogPtr) error) error {
	if stack == nil {
		return nil
	}
	if visit == nil {
		return n.WalkInternalChildrenBatch(stack, nil)
	}
	return n.WalkInternalChildrenBatch(stack, func(ptrs []page.LeafLogPtr) error {
		for i := range ptrs {
			if err := visit(ptrs[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// WalkInternalChildrenBatch walks an internal node's children without
// reconstructing separator keys or boxing page.ChildRef structs. For page-ref
// internal nodes, decoded child page IDs are appended directly to *stack; for
// leaf-log internal nodes, outer-leaf pointers are emitted in bounded slices to
// visitLeafBatch (valid only for the duration of each callback invocation).
func (n *Node) WalkInternalChildrenBatch(stack *[]uint64, visitLeafBatch func([]page.LeafLogPtr) error) error {
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}
	if n.IsTwigMetaPage() {
		return n.walkTwigMetaChildrenBatch(stack, visitLeafBatch)
	}
	if n.HasInternalTwigMeta() && stack != nil {
		if metaID := n.InternalTwigMetaPageID(); metaID != 0 {
			*stack = append(*stack, metaID)
		}
	}
	if n.internalPrefixCompressed() {
		if n.internalLeafLogRefs() {
			return n.walkInternalPrefixLeafLogPtrsBatch(visitLeafBatch)
		}
		if stack == nil {
			return nil
		}
		return n.walkInternalPrefixPageChildren(stack)
	}
	if n.internalBaseDelta() {
		if stack == nil {
			return nil
		}
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return err
		}
		children := *stack
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		dirOff := NodeHeaderSize
		for i := uint16(0); i < n.count; i++ {
			if dirOff+2 > len(n.data) {
				return ErrCorruptedNode
			}
			ptr := int(getUint16At(n.data, dirOff))
			dirOff += DirectoryEntrySize
			if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
				return ErrCorruptedNode
			}
			deltaStart := ptr + 2
			var childID uint64
			if deltaWidth == 2 {
				childID = meta.baseChildID + uint64(getUint16At(n.data, deltaStart))
			} else {
				childID = meta.baseChildID + uint64(binary.LittleEndian.Uint32(n.data[deltaStart:deltaStart+4]))
			}
			children = append(children, childID)
		}
		*stack = children
		return nil
	}

	if n.internalLeafLogRefs() {
		return n.walkInternalPlainLeafLogPtrsBatch(visitLeafBatch)
	}
	if stack == nil {
		return nil
	}
	children := *stack
	dirOff := NodeHeaderSize
	for i := uint16(0); i < n.count; i++ {
		if dirOff+2 > len(n.data) {
			return ErrCorruptedNode
		}
		ptr := int(getUint16At(n.data, dirOff))
		dirOff += DirectoryEntrySize
		if ptr+10 > len(n.data) {
			return ErrCorruptedNode
		}
		childID := binary.LittleEndian.Uint64(n.data[ptr+2 : ptr+10])
		children = append(children, childID)
	}
	*stack = children
	return nil
}

func (n *Node) walkInternalPlainLeafLogPtrsBatch(visitBatch func([]page.LeafLogPtr) error) error {
	if n.count == 0 {
		return nil
	}
	if visitBatch == nil {
		dirOff := NodeHeaderSize
		for i := uint16(0); i < n.count; i++ {
			if dirOff+2 > len(n.data) {
				return ErrCorruptedNode
			}
			ptr := int(getUint16At(n.data, dirOff))
			dirOff += DirectoryEntrySize
			if ptr+internalLeafLogRefHeaderSize > len(n.data) {
				return ErrCorruptedNode
			}
		}
		return nil
	}
	batch := internalLeafLogBatchPool.Get().(*[internalLeafLogWalkBatchStride]page.LeafLogPtr)
	err := n.walkInternalPlainLeafLogPtrsWithBuf(batch, visitBatch)
	internalLeafLogBatchPool.Put(batch)
	return err
}

func (n *Node) walkInternalPlainLeafLogPtrsWithBuf(
	batch *[internalLeafLogWalkBatchStride]page.LeafLogPtr,
	visitBatch func([]page.LeafLogPtr) error,
) error {
	dirOff := NodeHeaderSize
	batchLen := 0
	for i := uint16(0); i < n.count; i++ {
		if dirOff+2 > len(n.data) {
			return ErrCorruptedNode
		}
		ptr := int(getUint16At(n.data, dirOff))
		dirOff += DirectoryEntrySize
		if ptr+internalLeafLogRefHeaderSize > len(n.data) {
			return ErrCorruptedNode
		}
		batch[batchLen&(internalLeafLogWalkBatchStride-1)] = page.DecodeLogRecordRef(n.data[ptr+2 : ptr+2+page.LogRecordRefSize])
		batchLen++
		if batchLen == internalLeafLogWalkBatchStride {
			if err := visitBatch(batch[:]); err != nil {
				return err
			}
			batchLen = 0
		}
	}
	if batchLen > 0 {
		return visitBatch(batch[:batchLen])
	}
	return nil
}

// ForEachInternalLeafLogFileID visits the leaf-log FileIDs referenced by an
// internal node across compact prefix-compressed (O(numFiles) footer scan),
// non-compact prefix-compressed, base-delta, and plain internal node encodings.
// Non-leaf-log internal nodes make zero callback invocations and return nil.
func (n *Node) ForEachInternalLeafLogFileID(fn func(uint32) error) error {
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}
	if n.IsTwigMetaPage() {
		return n.forEachTwigMetaLeafLogFileID(fn)
	}
	if !n.internalLeafLogRefs() {
		return nil
	}
	if !n.internalPrefixCompressed() && n.internalBaseDelta() {
		return ErrCorruptedNode
	}
	handled, err := n.ForEachInternalCompactLeafLogFileID(fn)
	if err != nil || handled {
		return err
	}
	if fn == nil {
		return n.WalkInternalChildrenBatch(nil, nil)
	}
	var lastFileID uint32
	hasLast := false
	return n.WalkInternalChildrenBatch(nil, func(ptrs []page.LeafLogPtr) error {
		for i := range ptrs {
			fid := ptrs[i].FileID
			if !hasLast || fid != lastFileID {
				lastFileID = fid
				hasLast = true
				if err := fn(fid); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (n *Node) ForEachInternalChildID(fn func(uint64) error) error {
	if fn == nil {
		return nil
	}
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}
	if n.internalLeafLogRefs() {
		return ErrInvalidType
	}
	if n.internalPrefixCompressed() {
		return n.forEachInternalPrefixChildID(fn)
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return err
		}
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		dirOff := NodeHeaderSize
		for i := uint16(0); i < n.count; i++ {
			if dirOff+2 > len(n.data) {
				return ErrCorruptedNode
			}
			ptr := int(getUint16At(n.data, dirOff))
			dirOff += DirectoryEntrySize
			if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
				return ErrCorruptedNode
			}
			deltaStart := ptr + 2
			var childID uint64
			if deltaWidth == 2 {
				childID = meta.baseChildID + uint64(getUint16At(n.data, deltaStart))
			} else {
				childID = meta.baseChildID + uint64(binary.LittleEndian.Uint32(n.data[deltaStart:deltaStart+4]))
			}
			if err := fn(childID); err != nil {
				return err
			}
		}
		return nil
	}

	dirOff := NodeHeaderSize
	for i := uint16(0); i < n.count; i++ {
		if dirOff+2 > len(n.data) {
			return ErrCorruptedNode
		}
		ptr := int(getUint16At(n.data, dirOff))
		dirOff += DirectoryEntrySize
		if ptr+10 > len(n.data) {
			return ErrCorruptedNode
		}
		if err := fn(binary.LittleEndian.Uint64(n.data[ptr+2 : ptr+10])); err != nil {
			return err
		}
	}
	return nil
}

// ValidateInternalLeafLogRefs validates all entries of an
// InternalLeafLogRefsEnabled internal node in a single linear, allocation-free
// pass without materializing separator keys.
func (n *Node) ValidateInternalLeafLogRefs() error {
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}
	if !n.internalLeafLogRefs() {
		return ErrInvalidType
	}
	if n.internalPrefixCompressed() {
		return n.validateInternalPrefixLeafLogRefs()
	}
	dirOff := NodeHeaderSize
	for i := uint16(0); i < n.count; i++ {
		if dirOff+2 > len(n.data) {
			return ErrCorruptedNode
		}
		ptr := int(getUint16At(n.data, dirOff))
		dirOff += DirectoryEntrySize
		if ptr < NodeHeaderSize || ptr+internalLeafLogRefHeaderSize > len(n.data) {
			return ErrCorruptedNode
		}
		keyLen := int(binary.LittleEndian.Uint16(n.data[ptr : ptr+2]))
		if ptr+internalLeafLogRefHeaderSize+keyLen > len(n.data) {
			return ErrCorruptedNode
		}
	}
	return nil
}

type internalChildIterMode uint8

const (
	internalChildIterPlain internalChildIterMode = iota
	internalChildIterBaseDelta
	internalChildIterPrefix
)

// InternalChildIter lazily decodes and validates child page IDs of a
// non-leaf-log internal node in forward slot order (0..Count-1) with zero
// heap allocations and without reconstructing separator keys.
type InternalChildIter struct {
	data        []byte
	mode        internalChildIterMode
	deltaWidth  uint8
	entryHeader uint8
	count       uint16
	idx         uint16
	dirOff      int
	footerStart int
	baseChildID uint64

	prefixMeta internalPrefixMeta
	pos        int
	prevKeyLen int
	prefixSt   internalPrefixChildDecodeState
}

// NewInternalChildIter initializes a lazy, allocation-free forward slot
// iterator over a non-leaf-log internal node's child page IDs.
func (n *Node) NewInternalChildIter() (InternalChildIter, error) {
	if n.Type() != page.PageTypeInternal {
		return InternalChildIter{}, ErrInvalidType
	}
	if n.internalLeafLogRefs() {
		return InternalChildIter{}, ErrInvalidType
	}
	if n.internalPrefixCompressed() {
		m, err := n.parseInternalPrefixMeta()
		if err != nil {
			return InternalChildIter{}, err
		}
		if m.leafLogRefs {
			return InternalChildIter{}, ErrInvalidType
		}
		return InternalChildIter{
			data:       n.data,
			mode:       internalChildIterPrefix,
			count:      uint16(m.count),
			prefixMeta: m,
			pos:        m.streamStart,
		}, nil
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return InternalChildIter{}, err
		}
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		return InternalChildIter{
			data:        n.data,
			mode:        internalChildIterBaseDelta,
			deltaWidth:  uint8(deltaWidth),
			entryHeader: uint8(entryHeader),
			count:       n.count,
			dirOff:      NodeHeaderSize,
			footerStart: meta.footerStart,
			baseChildID: meta.baseChildID,
		}, nil
	}
	return InternalChildIter{
		data:   n.data,
		mode:   internalChildIterPlain,
		count:  n.count,
		dirOff: NodeHeaderSize,
	}, nil
}

// Next decodes and validates only the next slot in forward order.
func (it *InternalChildIter) Next() (uint64, bool, error) {
	if it.idx >= it.count {
		return 0, false, nil
	}
	switch it.mode {
	case internalChildIterPrefix:
		return it.nextPrefix()
	case internalChildIterBaseDelta:
		if it.dirOff+2 > len(it.data) {
			return 0, false, ErrCorruptedNode
		}
		ptr := int(getUint16At(it.data, it.dirOff))
		it.dirOff += DirectoryEntrySize
		entryHeader := int(it.entryHeader)
		if ptr < NodeHeaderSize || ptr+entryHeader > it.footerStart {
			return 0, false, ErrCorruptedNode
		}
		suffixLen := int(getUint16(it.data[ptr : ptr+2]))
		if ptr+entryHeader+suffixLen > it.footerStart {
			return 0, false, ErrCorruptedNode
		}
		deltaStart := ptr + 2
		var childID uint64
		if it.deltaWidth == 2 {
			childID = it.baseChildID + uint64(getUint16At(it.data, deltaStart))
		} else {
			childID = it.baseChildID + uint64(binary.LittleEndian.Uint32(it.data[deltaStart:deltaStart+4]))
		}
		it.idx++
		return childID, true, nil
	default:
		if it.dirOff+2 > len(it.data) {
			return 0, false, ErrCorruptedNode
		}
		ptr := int(getUint16At(it.data, it.dirOff))
		it.dirOff += DirectoryEntrySize
		if ptr < NodeHeaderSize || ptr+10 > len(it.data) {
			return 0, false, ErrCorruptedNode
		}
		keyLen := int(getUint16(it.data[ptr : ptr+2]))
		if ptr+10+keyLen > len(it.data) {
			return 0, false, ErrCorruptedNode
		}
		childID := binary.LittleEndian.Uint64(it.data[ptr+2 : ptr+10])
		it.idx++
		return childID, true, nil
	}
}

// GetInternalEntry reads the entry at the given index.
func (n *Node) GetInternalEntry(index uint16) (InternalEntry, error) {
	keyView, childRef, err := n.GetInternalEntryRefView(index)
	if err != nil {
		return InternalEntry{}, err
	}
	key := make([]byte, len(keyView))
	copy(key, keyView)
	return InternalEntry{Key: key, ChildPageID: childRef.Page, ChildRef: childRef}, nil
}

// GetInternalEntryView returns a view of the entry at the given index.
// For uncompressed internal pages, the returned key slice points directly into
// the node's backing page.
//
// For internal base-delta pages, the returned key slice is backed by a node
// scratch buffer and is only valid until the next internal entry decode call
// on the same node. Callers that need to retain the key must copy it.
func (n *Node) GetInternalEntryView(index uint16) (key []byte, childID uint64, err error) {
	key, childRef, err := n.GetInternalEntryRefView(index)
	if err != nil {
		return nil, 0, err
	}
	if childRef.Kind != page.ChildRefPage {
		return nil, 0, ErrInvalidType
	}
	return key, childRef.Page, nil
}

// ForEachInternalEntryRef visits every (key, childRef) entry of an internal
// node in ascending order in O(N) time. The key slice passed to fn is a view
// valid only for the duration of that callback invocation; callers that retain
// keys must copy them.
func (n *Node) ForEachInternalEntryRef(fn func(key []byte, childRef page.ChildRef) error) error {
	if fn == nil {
		return nil
	}
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}
	if n.internalPrefixCompressed() {
		return n.forEachInternalPrefixEntryRef(fn)
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return err
		}
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		var stackKey [256]byte
		keyBuf := stackKey[:0]
		count := n.Count()
		for i := uint16(0); i < count; i++ {
			offset, err := n.getOffset(i)
			if err != nil {
				return err
			}
			ptr := int(offset)
			if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
				return ErrCorruptedNode
			}
			suffixLen := int(getUint16(n.data[ptr : ptr+2]))
			deltaStart := ptr + 2
			var delta uint64
			if deltaWidth == 2 {
				delta = uint64(getUint16(n.data[deltaStart : deltaStart+2]))
			} else {
				delta = uint64(binary.LittleEndian.Uint32(n.data[deltaStart : deltaStart+4]))
			}
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixLen < 0 || suffixEnd > meta.footerStart {
				return ErrCorruptedNode
			}
			keyLen := len(meta.prefix) + suffixLen
			if n.fixedKeyScratch && keyLen > cap(n.keyScratch) {
				return ErrCorruptedNode
			}
			keyBuf = append(keyBuf[:0], meta.prefix...)
			keyBuf = append(keyBuf, n.data[suffixStart:suffixEnd]...)
			if err := fn(keyBuf[:len(keyBuf):len(keyBuf)], page.PageChildRef(meta.baseChildID+delta)); err != nil {
				return err
			}
		}
		return nil
	}
	count := n.Count()
	for i := uint16(0); i < count; i++ {
		keyView, childRef, err := n.GetInternalEntryRefView(i)
		if err != nil {
			return err
		}
		if err := fn(keyView, childRef); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) GetInternalEntryRefView(index uint16) (key []byte, childRef page.ChildRef, err error) {
	if n.internalPrefixCompressed() {
		return n.getInternalPrefixEntryRefView(index)
	}
	if n.internalLeafLogRefs() {
		offset, err := n.getOffset(index)
		if err != nil {
			return nil, page.ChildRef{}, err
		}
		ptr := int(offset)
		if ptr+internalLeafLogRefHeaderSize > len(n.data) {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}

		keyLen := binary.LittleEndian.Uint16(n.data[ptr : ptr+2])
		ref := page.DecodeLogRecordRef(n.data[ptr+2 : ptr+2+page.LogRecordRefSize])
		ptr += internalLeafLogRefHeaderSize
		if ptr+int(keyLen) > len(n.data) {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}

		key = n.data[ptr : ptr+int(keyLen)]
		return key, page.LeafLogChildRef(ref), nil
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return nil, page.ChildRef{}, err
		}
		offset, err := n.getOffset(index)
		if err != nil {
			return nil, page.ChildRef{}, err
		}
		ptr := int(offset)
		deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
		if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}

		suffixLen := int(getUint16(n.data[ptr : ptr+2]))
		deltaStart := ptr + 2
		var delta uint64
		if deltaWidth == 2 {
			delta = uint64(getUint16(n.data[deltaStart : deltaStart+2]))
		} else {
			delta = uint64(binary.LittleEndian.Uint32(n.data[deltaStart : deltaStart+4]))
		}
		suffixStart := ptr + entryHeader
		suffixEnd := suffixStart + suffixLen
		if suffixLen < 0 || suffixEnd > meta.footerStart {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}
		suffix := n.data[suffixStart:suffixEnd]

		keyLen := len(meta.prefix) + suffixLen
		out := n.ensureKeyScratch(keyLen)
		if len(out) != keyLen {
			return nil, page.ChildRef{}, ErrCorruptedNode
		}
		copy(out, meta.prefix)
		copy(out[len(meta.prefix):], suffix)
		return out, page.PageChildRef(meta.baseChildID + delta), nil
	}

	offset, err := n.getOffset(index)
	if err != nil {
		return nil, page.ChildRef{}, err
	}

	ptr := int(offset)
	if ptr+10 > len(n.data) {
		return nil, page.ChildRef{}, ErrCorruptedNode
	}

	keyLen := binary.LittleEndian.Uint16(n.data[ptr : ptr+2])
	childID := binary.LittleEndian.Uint64(n.data[ptr+2 : ptr+10])

	ptr += 10
	if ptr+int(keyLen) > len(n.data) {
		return nil, page.ChildRef{}, ErrCorruptedNode
	}

	key = n.data[ptr : ptr+int(keyLen)]
	return key, page.PageChildRef(childID), nil
}

// HasEmptyNonFirstInternalKey reports whether any child at index >= 1 carries
// an empty separator key without reconstructing healthy keys or touching
// keyScratch. It detects legacy pre-fix coalesceInternalChildren layouts in
// O(1) per entry for fixed/offset encodings and a single forward pass for
// prefix-compressed internal nodes.
func (n *Node) HasEmptyNonFirstInternalKey() (bool, error) {
	if n.ptype != page.PageTypeInternal || n.count <= 1 {
		return false, nil
	}
	if n.internalPrefixCompressed() {
		m, err := n.parseInternalPrefixMeta()
		if err != nil {
			return false, err
		}
		if m.count <= 1 {
			return false, nil
		}
		data := n.data
		limit := m.streamEnd
		restarts := (m.count + internalPrefixRestartInterval - 1) / internalPrefixRestartInterval
		for r := 0; r < restarts; r++ {
			pos := int(getUint16At(data, NodeHeaderSize+r*DirectoryEntrySize))
			if pos < m.streamStart || pos >= m.streamEnd {
				return false, ErrCorruptedNode
			}
			var st internalPrefixChildDecodeState
			startIdx := r * internalPrefixRestartInterval
			endIdx := startIdx + internalPrefixRestartInterval
			if endIdx > m.count {
				endIdx = m.count
			}
			keyLen := 0
			for i := startIdx; i < endIdx; i++ {
				isRestart := i == startIdx
				sLen := 0
				if !isRestart {
					sv, npos, ok := readUvarintFast(data, pos, limit)
					if !ok || sv > uint64(keyLen) {
						return false, ErrCorruptedNode
					}
					sLen = int(sv)
					pos = npos
				}
				sufV, npos, ok := readUvarintFast(data, pos, limit)
				if !ok || sufV > uint64(limit-npos) {
					return false, ErrCorruptedNode
				}
				keyLen = sLen + int(sufV)
				if i > 0 && keyLen == 0 {
					return true, nil
				}
				pos = npos + int(sufV)
				np, derr := advanceInternalPrefixChild(data, pos, limit, isRestart, &m, &st)
				if derr != nil {
					return false, derr
				}
				pos = np
			}
		}
		return false, nil
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return false, err
		}
		if len(meta.prefix) > 0 {
			return false, nil
		}
		_, entryHeader := n.internalBaseDeltaEntryWidths()
		for i := uint16(1); i < n.count; i++ {
			offset, err := n.getOffset(i)
			if err != nil {
				return false, err
			}
			ptr := int(offset)
			if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
				return false, ErrCorruptedNode
			}
			if getUint16(n.data[ptr:ptr+2]) == 0 {
				return true, nil
			}
		}
		return false, nil
	}
	if n.internalLeafLogRefs() {
		for i := uint16(1); i < n.count; i++ {
			offset, err := n.getOffset(i)
			if err != nil {
				return false, err
			}
			ptr := int(offset)
			if ptr+internalLeafLogRefHeaderSize > len(n.data) {
				return false, ErrCorruptedNode
			}
			if binary.LittleEndian.Uint16(n.data[ptr:ptr+2]) == 0 {
				return true, nil
			}
		}
		return false, nil
	}
	for i := uint16(1); i < n.count; i++ {
		offset, err := n.getOffset(i)
		if err != nil {
			return false, err
		}
		ptr := int(offset)
		if ptr+10 > len(n.data) {
			return false, ErrCorruptedNode
		}
		if binary.LittleEndian.Uint16(n.data[ptr:ptr+2]) == 0 {
			return true, nil
		}
	}
	return false, nil
}

// InternalFenceBounds returns exact subtree bounds when persisted on this
// internal page: low inclusive and high exclusive. A nil/empty high bound means
// unbounded.
func (n *Node) InternalFenceBounds() (low, high []byte, ok bool, err error) {
	if !n.internalBaseDelta() || !n.internalFenceBounds() {
		return nil, nil, false, nil
	}
	meta, err := n.internalBaseDeltaMeta()
	if err != nil {
		return nil, nil, false, err
	}
	return meta.low, meta.high, true, nil
}

// SearchInternal performs a binary search for the given key in an Internal Node.
// Returns the index of the child that covers the range containing key.
// Logic: Find largest index i such that Entry[i].Key <= key.
// If key < Entry[0].Key, returns index 0 (Left-most child rule usually handles this).
func (n *Node) SearchInternal(key []byte) (uint16, bool) {
	if n.internalPrefixCompressed() {
		idx, _, found, err := n.searchInternalPrefix(key)
		if err != nil {
			return 0, false
		}
		return idx, found
	}
	if n.internalBaseDelta() {
		meta, err := n.internalBaseDeltaMeta()
		if err != nil {
			return 0, false
		}

		data := n.data
		count := n.Count()
		if count == 0 {
			return 0, false
		}
		keySuffix := key
		if len(meta.prefix) > 0 {
			prefixLen := len(meta.prefix)
			if len(key) < prefixLen {
				cmp := bytes.Compare(meta.prefix[:len(key)], key)
				if cmp != 0 {
					if cmp < 0 {
						return count - 1, true
					}
					return 0, false
				}
				// key is a strict prefix of all entry keys.
				return 0, false
			}
			cmp := bytes.Compare(meta.prefix, key[:prefixLen])
			if cmp != 0 {
				if cmp < 0 {
					return count - 1, true
				}
				return 0, false
			}
			keySuffix = key[prefixLen:]
		}

		_, entryHeader := n.internalBaseDeltaEntryWidths()
		if count <= smallSearchThreshold {
			last := -1
			for i := 0; i < int(count); i++ {
				offset := getUint16(data[NodeHeaderSize+i*2:])
				ptr := int(offset)
				if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
					return 0, false
				}
				suffixLen := int(getUint16(data[ptr : ptr+2]))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixLen < 0 || suffixEnd > meta.footerStart {
					return 0, false
				}
				cmp := compareInternalSuffixAt(data, suffixStart, suffixLen, keySuffix)
				if cmp <= 0 {
					last = i
					continue
				}
				break
			}
			if last >= 0 {
				return uint16(last), true
			}
			return 0, false
		}

		i, j := 0, int(count)
		for i < j {
			h := int(uint(i+j) >> 1)
			offset := getUint16(data[NodeHeaderSize+h*2:])
			ptr := int(offset)
			if ptr < NodeHeaderSize || ptr+entryHeader > meta.footerStart {
				return 0, false
			}
			suffixLen := int(getUint16(data[ptr : ptr+2]))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixLen < 0 || suffixEnd > meta.footerStart {
				return 0, false
			}

			cmp := compareInternalSuffixAt(data, suffixStart, suffixLen, keySuffix)
			if cmp <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}

		if i > 0 {
			return uint16(i - 1), true
		}
		return 0, false
	}

	data := n.data
	count := n.Count()
	if count == 0 {
		return 0, false
	}
	entryHeader := n.internalPlainEntryHeaderSize()
	if count <= smallSearchThreshold {
		last := -1
		for i := 0; i < int(count); i++ {
			offset := binary.LittleEndian.Uint16(data[NodeHeaderSize+i*2:])
			ptr := int(offset)
			keyLen := binary.LittleEndian.Uint16(data[ptr : ptr+2])
			keyPtr := ptr + entryHeader
			cmp := compareInternalSuffix(data[keyPtr:keyPtr+int(keyLen)], key)
			if cmp <= 0 {
				last = i
				continue
			}
			break
		}
		if last >= 0 {
			return uint16(last), true
		}
		return 0, false
	}

	i, j := 0, int(count)

	// Find first element > key, then subtract 1
	// Upper Bound
	for i < j {
		h := int(uint(i+j) >> 1)

		offset := binary.LittleEndian.Uint16(data[NodeHeaderSize+h*2:])
		ptr := int(offset)
		keyLen := binary.LittleEndian.Uint16(data[ptr : ptr+2])
		keyPtr := ptr + entryHeader

		// Compare Entry.Key vs Key
		// We want to find position where Key would be inserted
		cmp := compareInternalSuffix(data[keyPtr:keyPtr+int(keyLen)], key)

		if cmp <= 0 { // Entry.Key <= Key
			i = h + 1
		} else {
			j = h
		}
	}

	// i is the first index where Entry.Key > Key.
	// So i-1 is the largest index where Entry.Key <= Key.
	if i > 0 {
		return uint16(i - 1), true
	}

	// If i == 0, it means Key < Entry[0].Key.
	// Return 0 (left-most child).
	return 0, false // found=false implies exact match? No.
	// Search usually returns the index to follow.
	// Let's rely on index.
}

// SearchInternalChildID resolves the child page ID for key in a single logical
// search. The found return value matches SearchInternal: true when key is >= at
// least one separator in this page.
func (n *Node) SearchInternalChildID(key []byte) (childID uint64, found bool, err error) {
	if n.internalPrefixCompressed() {
		_, ref, found, err := n.searchInternalPrefix(key)
		if err != nil {
			return 0, false, err
		}
		if ref.Kind != page.ChildRefPage {
			return 0, false, ErrInvalidType
		}
		return ref.Page, found, nil
	}
	if n.internalLeafLogRefs() {
		ref, found, err := n.SearchInternalChildRef(key)
		if err != nil {
			return 0, false, err
		}
		if ref.Kind != page.ChildRefPage {
			return 0, found, ErrInvalidType
		}
		return ref.Page, found, nil
	}
	count := n.Count()
	if count == 0 {
		return 0, false, ErrCorruptedNode
	}

	if !n.internalBaseDelta() {
		fixedBE8 := len(key) == 8
		targetBE8 := uint64(0)
		if fixedBE8 {
			targetBE8 = getUint64BEAt(key, 0)
		}
		data := n.data
		if count <= smallSearchThreshold {
			lastIdx := -1
			lastChild := uint64(0)
			for i := 0; i < int(count); i++ {
				offset := getUint16At(data, NodeHeaderSize+i*2)
				ptr := int(offset)
				if ptr < NodeHeaderSize || ptr+10 > len(data) {
					return 0, false, ErrCorruptedNode
				}
				keyLen := int(getUint16At(data, ptr))
				keyPtr := ptr + 10
				keyEnd := keyPtr + keyLen
				if keyEnd > len(data) {
					return 0, false, ErrCorruptedNode
				}
				cmp := 0
				if fixedBE8 && keyLen == 8 {
					entryBE8 := getUint64BEAt(data, keyPtr)
					if entryBE8 < targetBE8 {
						cmp = -1
					} else if entryBE8 > targetBE8 {
						cmp = 1
					}
				} else {
					cmp = compareInternalSuffix(data[keyPtr:keyEnd], key)
				}
				if cmp <= 0 {
					lastIdx = i
					lastChild = getUint64LEAt(data, ptr+2)
					continue
				}
				break
			}
			if lastIdx >= 0 {
				return lastChild, true, nil
			}
			ptr := int(getUint16At(data, NodeHeaderSize))
			if ptr < NodeHeaderSize || ptr+10 > len(data) {
				return 0, false, ErrCorruptedNode
			}
			return getUint64LEAt(data, ptr+2), false, nil
		}

		i, j := 0, int(count)
		for i < j {
			h := int(uint(i+j) >> 1)
			offset := getUint16At(data, NodeHeaderSize+h*2)
			ptr := int(offset)
			if ptr < NodeHeaderSize || ptr+10 > len(data) {
				return 0, false, ErrCorruptedNode
			}
			keyLen := int(getUint16At(data, ptr))
			keyPtr := ptr + 10
			keyEnd := keyPtr + keyLen
			if keyEnd > len(data) {
				return 0, false, ErrCorruptedNode
			}
			cmp := 0
			if fixedBE8 && keyLen == 8 {
				entryBE8 := getUint64BEAt(data, keyPtr)
				if entryBE8 < targetBE8 {
					cmp = -1
				} else if entryBE8 > targetBE8 {
					cmp = 1
				}
			} else {
				cmp = compareInternalSuffix(data[keyPtr:keyEnd], key)
			}
			if cmp <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}

		chosen := 0
		if i > 0 {
			chosen = i - 1
		}
		ptr := int(getUint16At(data, NodeHeaderSize+chosen*2))
		if ptr < NodeHeaderSize || ptr+10 > len(data) {
			return 0, false, ErrCorruptedNode
		}
		return getUint64LEAt(data, ptr+2), i > 0, nil
	}

	data := n.data
	prefixStart, prefixLen, footerStart, baseChildID, err := internalBaseDeltaSearchHeader(data, count)
	if err != nil {
		return 0, false, err
	}
	body := data[:footerStart]
	deltaWidth, entryHeader := n.internalBaseDeltaEntryWidths()
	keySuffix := key
	if prefixLen > 0 {
		prefix := data[prefixStart : prefixStart+prefixLen]
		if len(key) < prefixLen {
			cmp := bytes.Compare(prefix[:len(key)], key)
			if cmp != 0 {
				if cmp < 0 {
					childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, int(count)-1, deltaWidth, entryHeader)
					return childID, true, err
				}
				childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, 0, deltaWidth, entryHeader)
				return childID, false, err
			}
			// key is a strict prefix of all entry keys.
			childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, 0, deltaWidth, entryHeader)
			return childID, false, err
		}
		cmp := bytes.Compare(prefix, key[:prefixLen])
		if cmp != 0 {
			if cmp < 0 {
				childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, int(count)-1, deltaWidth, entryHeader)
				return childID, true, err
			}
			childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, 0, deltaWidth, entryHeader)
			return childID, false, err
		}
		keySuffix = key[prefixLen:]
	}

	keySuffixLen := len(keySuffix)

	if count <= smallSearchThreshold {
		last := -1
		lastPtr := 0
		switch keySuffixLen {
		case 1:
			keyByte := keySuffix[0]
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 1 {
					if body[suffixStart] <= keyByte {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 2:
			keyU16 := getUint16BEAt(keySuffix, 0)
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 2 {
					if getUint16BEAt(body, suffixStart) <= keyU16 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 3:
			keyU32 := uint32(keySuffix[0])<<16 | uint32(getUint16BEAt(keySuffix, 1))
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 3 {
					if uint32(body[suffixStart])<<16|uint32(getUint16BEAt(body, suffixStart+1)) <= keyU32 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 4:
			keyU32 := getUint32BEAt(keySuffix, 0)
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 4 {
					if getUint32BEAt(body, suffixStart) <= keyU32 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 5:
			keyU64 := uint64(keySuffix[0])<<32 | uint64(getUint32BEAt(keySuffix, 1))
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 5 {
					if uint64(body[suffixStart])<<32|uint64(getUint32BEAt(body, suffixStart+1)) <= keyU64 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 6:
			keyU64 := uint64(getUint16BEAt(keySuffix, 0))<<32 | uint64(getUint32BEAt(keySuffix, 2))
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 6 {
					if uint64(getUint16BEAt(body, suffixStart))<<32|uint64(getUint32BEAt(body, suffixStart+2)) <= keyU64 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 7:
			keyU64 := uint64(keySuffix[0])<<48 | uint64(getUint16BEAt(keySuffix, 1))<<32 | uint64(getUint32BEAt(keySuffix, 3))
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 7 {
					if uint64(body[suffixStart])<<48|uint64(getUint16BEAt(body, suffixStart+1))<<32|uint64(getUint32BEAt(body, suffixStart+3)) <= keyU64 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		case 8:
			keyU64 := getUint64BEAt(keySuffix, 0)
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if suffixLen == 8 {
					if getUint64BEAt(body, suffixStart) <= keyU64 {
						last = i
						lastPtr = ptr
						continue
					}
					break
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		default:
			for i := 0; i < int(count); i++ {
				ptr := int(getUint16At(body, NodeHeaderSize+i*2))
				if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
					return 0, false, ErrCorruptedNode
				}
				suffixLen := int(getUint16At(body, ptr))
				suffixStart := ptr + entryHeader
				suffixEnd := suffixStart + suffixLen
				if suffixEnd > footerStart {
					return 0, false, ErrCorruptedNode
				}
				if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
					last = i
					lastPtr = ptr
					continue
				}
				break
			}
		}
		if last >= 0 {
			childID, err := internalBaseDeltaChildIDAtPtrRaw(body, baseChildID, lastPtr, deltaWidth, entryHeader)
			return childID, true, err
		}
		childID, err := internalBaseDeltaChildIDAtIndexRaw(body, count, baseChildID, 0, deltaWidth, entryHeader)
		return childID, false, err
	}

	i, j := 0, int(count)
	switch keySuffixLen {
	case 1:
		keyByte := keySuffix[0]
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 1 {
				if body[suffixStart] <= keyByte {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 2:
		keyU16 := getUint16BEAt(keySuffix, 0)
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 2 {
				if getUint16BEAt(body, suffixStart) <= keyU16 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 3:
		keyU32 := uint32(keySuffix[0])<<16 | uint32(getUint16BEAt(keySuffix, 1))
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 3 {
				if uint32(body[suffixStart])<<16|uint32(getUint16BEAt(body, suffixStart+1)) <= keyU32 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 4:
		keyU32 := getUint32BEAt(keySuffix, 0)
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 4 {
				if getUint32BEAt(body, suffixStart) <= keyU32 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 5:
		keyU64 := uint64(keySuffix[0])<<32 | uint64(getUint32BEAt(keySuffix, 1))
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 5 {
				if uint64(body[suffixStart])<<32|uint64(getUint32BEAt(body, suffixStart+1)) <= keyU64 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 6:
		keyU64 := uint64(getUint16BEAt(keySuffix, 0))<<32 | uint64(getUint32BEAt(keySuffix, 2))
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 6 {
				if uint64(getUint16BEAt(body, suffixStart))<<32|uint64(getUint32BEAt(body, suffixStart+2)) <= keyU64 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 7:
		keyU64 := uint64(keySuffix[0])<<48 | uint64(getUint16BEAt(keySuffix, 1))<<32 | uint64(getUint32BEAt(keySuffix, 3))
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 7 {
				if uint64(body[suffixStart])<<48|uint64(getUint16BEAt(body, suffixStart+1))<<32|uint64(getUint32BEAt(body, suffixStart+3)) <= keyU64 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	case 8:
		keyU64 := getUint64BEAt(keySuffix, 0)
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if suffixLen == 8 {
				if getUint64BEAt(body, suffixStart) <= keyU64 {
					i = h + 1
				} else {
					j = h
				}
			} else if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	default:
		for i < j {
			h := int(uint(i+j) >> 1)
			ptr := int(getUint16At(body, NodeHeaderSize+h*2))
			if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
				return 0, false, ErrCorruptedNode
			}
			suffixLen := int(getUint16At(body, ptr))
			suffixStart := ptr + entryHeader
			suffixEnd := suffixStart + suffixLen
			if suffixEnd > footerStart {
				return 0, false, ErrCorruptedNode
			}
			if bytes.Compare(body[suffixStart:suffixEnd], keySuffix) <= 0 {
				i = h + 1
			} else {
				j = h
			}
		}
	}

	if i > 0 {
		ptr := int(getUint16At(body, NodeHeaderSize+(i-1)*DirectoryEntrySize))
		if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
			return 0, false, ErrCorruptedNode
		}
		deltaStart := ptr + 2
		if deltaWidth == 2 {
			return baseChildID + uint64(getUint16At(body, deltaStart)), true, nil
		}
		return baseChildID + uint64(getUint32LEAt(body, deltaStart)), true, nil
	}
	ptr := int(getUint16At(body, NodeHeaderSize))
	if ptr < NodeHeaderSize || ptr+entryHeader > footerStart {
		return 0, false, ErrCorruptedNode
	}
	deltaStart := ptr + 2
	if deltaWidth == 2 {
		return baseChildID + uint64(getUint16At(body, deltaStart)), false, nil
	}
	return baseChildID + uint64(getUint32LEAt(body, deltaStart)), false, nil
}

func (n *Node) SearchInternalChildRef(key []byte) (childRef page.ChildRef, found bool, err error) {
	if n.internalPrefixCompressed() {
		_, ref, found, err := n.searchInternalPrefix(key)
		return ref, found, err
	}
	if !n.internalLeafLogRefs() {
		childID, found, err := n.SearchInternalChildID(key)
		if err != nil {
			return page.ChildRef{}, false, err
		}
		return page.PageChildRef(childID), found, nil
	}
	idx, found := n.SearchInternal(key)
	ref, err := n.GetInternalChildRef(idx)
	return ref, found, err
}

// SearchInternalWithCompare is like SearchInternal but uses the provided compare
// function to compare entry keys against the search key.
func (n *Node) SearchInternalWithCompare(key []byte, cmpFn func(a, b []byte) int) (uint16, bool) {
	if cmpFn == nil {
		return n.SearchInternal(key)
	}

	count := n.Count()
	if count == 0 {
		return 0, false
	}

	i, j := 0, int(count)
	for i < j {
		h := int(uint(i+j) >> 1)
		k, _, err := n.GetInternalEntryView(uint16(h))
		if err != nil {
			return 0, false
		}
		if cmpFn(k, key) <= 0 {
			i = h + 1
		} else {
			j = h
		}
	}

	if i > 0 {
		return uint16(i - 1), true
	}
	return 0, false
}

// AddInternalChild inserts or updates an internal entry while maintaining sorted
// order.
//
// It is intended for point updates and small in-memory manipulations. Write paths
// that rebuild pages in bulk should prefer Builder.
func (n *Node) AddInternalChild(key []byte, childPageID uint64) error {
	if n.Type() != page.PageTypeInternal {
		return ErrInvalidType
	}

	entrySize := 2 + 8 + len(key)

	// Lower-bound insert position (first entry >= key).
	count := n.Count()
	i, j := 0, int(count)
	for i < j {
		h := int(uint(i+j) >> 1)
		offset := binary.LittleEndian.Uint16(n.data[NodeHeaderSize+h*2:])
		ptr := int(offset)
		keyLen := binary.LittleEndian.Uint16(n.data[ptr : ptr+2])
		keyPtr := ptr + 10
		cmp := bytes.Compare(n.data[keyPtr:keyPtr+int(keyLen)], key)
		if cmp < 0 {
			i = h + 1
		} else {
			j = h
		}
	}
	idx := uint16(i)

	needed := entrySize + DirectoryEntrySize
	if n.FreeSpace() < needed {
		if err := n.Compact(); err != nil {
			return err
		}
		if n.FreeSpace() < needed {
			return ErrNodeFull
		}
	}

	buf := make([]byte, entrySize)
	putUint16(buf[0:2], uint16(len(key)))
	binary.LittleEndian.PutUint64(buf[2:10], childPageID)
	copy(buf[10:], key)

	heapStart := int(page.PageSize)
	for k := uint16(0); k < count; k++ {
		off := getUint16(n.data[NodeHeaderSize+int(k)*2:])
		if int(off) < heapStart && off != 0 {
			heapStart = int(off)
		}
	}

	newOffset := heapStart - entrySize
	dirEnd := NodeHeaderSize + int(count)*2 + 2
	if newOffset < dirEnd {
		return ErrNodeFull
	}

	copy(n.data[newOffset:], buf)

	srcPos := NodeHeaderSize + int(idx)*2
	destPos := srcPos + 2
	moveLen := int(count-idx) * 2
	if moveLen > 0 {
		copy(n.data[destPos:destPos+moveLen], n.data[srcPos:srcPos+moveLen])
	}
	n.setOffset(idx, uint16(newOffset))
	n.SetCount(count + 1)

	n.UpdateChecksum()
	return nil
}
