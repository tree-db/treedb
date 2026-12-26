package tree

import (
	"context"
	"errors"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

var errTwigDeltaFallback = errors.New("tree: twig delta fallback")

// loadTwigMetaView loads a dirty twig's TwigMeta descriptor page (and its
// paired TwigBloom page when needBloom is true), consulting t.twigMetaCache
// first to avoid cold index.db faults.
func (t *Tree) loadTwigMetaView(metaPageID uint64, verifyAlways bool, needBloom bool) (node.TwigMetaView, error) {
	if !verifyAlways && t.twigMetaCache != nil {
		if entry, ok := t.twigMetaCache.Get(metaPageID); ok {
			return node.ParseTwigMetaWithBloomView(entry.Meta[:], entry.Bloom[:])
		}
	}
	metaNode, err := t.loadNodeView(metaPageID, verifyAlways)
	if err != nil {
		return node.TwigMetaView{}, err
	}
	meta, err := node.ParseTwigMetaView(metaNode.Data())
	if err != nil {
		return node.TwigMetaView{}, err
	}
	if !needBloom {
		return meta, nil
	}
	bloomID := meta.BloomPageID()
	if bloomID == 0 {
		return node.TwigMetaView{}, node.ErrCorruptedNode
	}
	bloomNode, err := t.loadNodeView(bloomID, verifyAlways)
	if err != nil {
		return node.TwigMetaView{}, err
	}
	if err := meta.AttachBloom(bloomNode.Data()); err != nil {
		return node.TwigMetaView{}, err
	}
	if t.twigMetaCache != nil {
		t.twigMetaCache.Put(metaPageID, bloomID, metaNode.Data(), bloomNode.Data())
	}
	return meta, nil
}

// lookupTwigEntry resolves key against a dirty height-1 twig's run[3..0] delta
// overlay for Tree.getEntry. If key is found (put or tombstone) in any delta
// run, resolved=true is returned and the caller exits immediately with 0
// base-leaf reads.
func (t *Tree) lookupTwigEntry(
	twig *node.Node,
	childIdx uint16,
	key, keyScratch, leafScratch []byte,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
	copyLeaf *fixedLeafLogPointCopy,
	bounded bool,
	verifyAlways bool,
	consume func(node.LeafEntry) error,
) (entry node.LeafEntry, resolved bool, err error) {
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), verifyAlways, true)
	if err != nil {
		return node.LeafEntry{}, false, err
	}
	h := node.TwigBloomHash(key)

	for r := node.TwigMetaRunCount - 1; r >= 0; r-- {
		if meta.RunPages(r) == 0 || !meta.BloomMayContain(r, h) {
			continue
		}
		lo, hi := meta.FindChildRange(r, childIdx)
		for p := lo; p < hi; p++ {
			desc := meta.Desc(r, p)
			var deltaNode node.Node
			var borrowedLease LeafLogPageViewLease
			if copyLeaf != nil {
				if copyLeaf.readView != nil && consume != nil {
					borrowedLease, err = t.loadFixedPointLeafWithView(&deltaNode, desc.Ptr, leafScratch, copyLeaf, verifyAlways)
					if err != nil {
						return node.LeafEntry{}, false, err
					}
				} else if err := t.loadFixedPointLeafWithProof(&deltaNode, desc.Ptr, leafScratch, copyLeaf, verifyAlways); err != nil {
					return node.LeafEntry{}, false, err
				}
			} else if err := t.loadReadRefInto(&deltaNode, page.LeafLogChildRef(desc.Ptr), verifyAlways, keyScratch, leafScratch, readLeaf, bounded); err != nil {
				return node.LeafEntry{}, false, err
			}
			if bounded {
				deltaNode.SetFixedKeyScratch(keyScratch)
			}
			idx, found, sErr := deltaNode.SearchLeaf(key)
			if sErr != nil {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				return node.LeafEntry{}, false, sErr
			}
			if !found {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				continue
			}
			k, v, ptr, flags, rev, gErr := deltaNode.GetLeafEntryViewWithRevision(idx)
			if gErr != nil {
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				return node.LeafEntry{}, false, gErr
			}
			res := node.LeafEntry{
				Key:      k,
				Value:    v,
				ValuePtr: ptr,
				Flags:    flags,
				Revision: rev,
			}
			if consume != nil {
				cErr := consume(res)
				if borrowedLease != nil {
					borrowedLease.ReleaseLeafLogPageView()
				}
				return node.LeafEntry{}, true, cErr
			}
			if borrowedLease != nil {
				borrowedLease.ReleaseLeafLogPageView()
			}
			return res, true, nil
		}
	}
	return node.LeafEntry{}, false, nil
}

// lookupTwigValueView resolves key against a dirty height-1 twig's run[3..0]
// delta overlay for Tree.lookupLeafValueView (the hot path for Get/GetAppend/GetUnsafe).
func (t *Tree) lookupTwigValueView(
	twig *node.Node,
	childIdx uint16,
	key, dst []byte,
	appendMode bool,
	verifyAlways bool,
) (val []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, appended bool, resolved bool, err error) {
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), verifyAlways, true)
	if err != nil {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, err
	}
	h := node.TwigBloomHash(key)

	for r := node.TwigMetaRunCount - 1; r >= 0; r-- {
		if meta.RunPages(r) == 0 || !meta.BloomMayContain(r, h) {
			continue
		}
		lo, hi := meta.FindChildRange(r, childIdx)
		for p := lo; p < hi; p++ {
			desc := meta.Desc(r, p)
			var deltaNode node.Node
			if appendMode {
				lease, lErr := t.loadLeafNodeForGetMany(&deltaNode, page.LeafLogChildRef(desc.Ptr), verifyAlways)
				if lErr != nil {
					lease.Release()
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, lErr
				}
				idx, found, sErr := deltaNode.SearchLeaf(key)
				if sErr != nil {
					lease.Release()
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, sErr
				}
				if !found {
					lease.Release()
					continue
				}
				v, vp, fl, rev, gErr := deltaNode.GetLeafValueViewWithRevision(idx)
				if gErr != nil {
					lease.Release()
					return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, gErr
				}
				if fl&(node.FlagPointer|node.FlagTombstone) == 0 {
					out := dst
					if v != nil {
						out = append(dst, v...)
					}
					lease.Release()
					return out, vp, fl, rev, true, true, nil
				}
				lease.Release()
				return nil, vp, fl, rev, false, true, nil
			}
			// Non-append mode (GetUnsafe): load via standard view path.
			if err := t.loadChildRefViewInto(&deltaNode, page.LeafLogChildRef(desc.Ptr), verifyAlways, false); err != nil {
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, err
			}
			idx, found, sErr := deltaNode.SearchLeaf(key)
			if sErr != nil {
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, sErr
			}
			if !found {
				continue
			}
			v, vp, fl, rev, gErr := deltaNode.GetLeafValueViewWithRevision(idx)
			if gErr != nil {
				return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, gErr
			}
			return v, vp, fl, rev, false, true, nil
		}
	}
	return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false, nil
}

// visitTwigPointView probes a dirty twig's run[3..0] for Tree.visitPointView.
func (t *Tree) visitTwigPointView(
	twig *node.Node,
	childIdx uint16,
	key []byte,
	outIndex int,
	fn GetManyViewFunc,
	verifyAlways bool,
	pointerScratch **leafRefPageScratch,
	leafValScratch *[]byte,
) (resolved bool, err error) {
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), verifyAlways, true)
	if err != nil {
		return false, err
	}
	h := node.TwigBloomHash(key)

	for r := node.TwigMetaRunCount - 1; r >= 0; r-- {
		if meta.RunPages(r) == 0 || !meta.BloomMayContain(r, h) {
			continue
		}
		lo, hi := meta.FindChildRange(r, childIdx)
		for p := lo; p < hi; p++ {
			desc := meta.Desc(r, p)
			var deltaNode node.Node
			lease, lErr := t.loadLeafNodeForGetMany(&deltaNode, page.LeafLogChildRef(desc.Ptr), verifyAlways)
			if lErr != nil {
				lease.Release()
				return false, lErr
			}
			idx, found, sErr := deltaNode.SearchLeaf(key)
			if sErr != nil {
				lease.Release()
				return false, sErr
			}
			if !found {
				lease.Release()
				continue
			}
			val, ptr, flags, gErr := deltaNode.GetLeafValueView(idx)
			if gErr != nil {
				lease.Release()
				return false, gErr
			}
			if flags&node.FlagTombstone != 0 {
				lease.Release()
				return true, fn(outIndex, key, nil, false)
			}
			if flags&node.FlagPointer != 0 {
				lease.Release()
				val, err = t.pointerValueViewForKey(key, ptr, pointerScratch)
				if err != nil {
					return true, err
				}
				if len(val) == 0 {
					val = treeGetManyEmptyValue
				}
				return true, fn(outIndex, key, val, true)
			}
			if len(val) == 0 {
				lease.Release()
				return true, fn(outIndex, key, treeGetManyEmptyValue, true)
			}
			buf := append((*leafValScratch)[:0], val...)
			lease.Release()
			err = fn(outIndex, key, buf, true)
			if cap(buf) <= 1<<20 {
				*leafValScratch = buf[:0]
			} else {
				*leafValScratch = nil
			}
			return true, err
		}
	}
	return false, nil
}

// appendTwigPointValue probes a dirty twig's run[3..0] for Tree.appendPointValue.
func (t *Tree) appendTwigPointValue(
	twig *node.Node,
	childIdx uint16,
	key []byte,
	out [][]byte,
	outIndex int,
	arena []byte,
	verifyAlways bool,
) ([]byte, bool, error) {
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), verifyAlways, true)
	if err != nil {
		return arena, false, err
	}
	h := node.TwigBloomHash(key)

	for r := node.TwigMetaRunCount - 1; r >= 0; r-- {
		if meta.RunPages(r) == 0 || !meta.BloomMayContain(r, h) {
			continue
		}
		lo, hi := meta.FindChildRange(r, childIdx)
		for p := lo; p < hi; p++ {
			desc := meta.Desc(r, p)
			var deltaNode node.Node
			lease, lErr := t.loadLeafNodeForGetMany(&deltaNode, page.LeafLogChildRef(desc.Ptr), verifyAlways)
			if lErr != nil {
				lease.Release()
				return arena, false, lErr
			}
			idx, found, sErr := deltaNode.SearchLeaf(key)
			if sErr != nil {
				lease.Release()
				return arena, false, sErr
			}
			if !found {
				lease.Release()
				continue
			}
			val, ptr, flags, gErr := deltaNode.GetLeafValueView(idx)
			if gErr != nil {
				lease.Release()
				return arena, false, gErr
			}
			if flags&node.FlagTombstone != 0 {
				lease.Release()
				out[outIndex] = nil
				return arena, true, nil
			}
			start := len(arena)
			if flags&node.FlagPointer != 0 {
				lease.Release()
				arena, err = t.appendPointerValueForKey(key, ptr, arena)
				if err != nil {
					return arena, true, err
				}
			} else {
				if val != nil {
					recordTreeGetAppendInline(len(val))
					arena = append(arena, val...)
				} else {
					recordTreeGetAppendInline(0)
				}
				lease.Release()
			}
			if len(arena) == start {
				out[outIndex] = treeGetManyEmptyValue
			} else {
				out[outIndex] = arena[start:len(arena):len(arena)]
			}
			return arena, true, nil
		}
	}
	return arena, false, nil
}

// --- Pooled merged twig cursor for Iterator (forward, reverse, Seek) and CountRange ---

const twigMergeSourceCount = 1 + node.TwigMetaRunCount // 0=base, 1..4=run[0..3]

type twigMergeSource struct {
	valid        bool
	pending      bool
	needSeek     bool
	pendingBound uint16 // FirstChild (forward) or LastChild (reverse) of deferred delta page
	pageIdx      int
	entryIdx     int
	node         node.Node
	pageBuf      [page.PageSize]byte
	keyScratch   []byte
	key          []byte
	val          []byte
	ptr          page.ValuePtr
	flags        byte
	rev          page.EntryRevision
}

func (s *twigMergeSource) reset(keepFixedScratch bool) {
	s.valid = false
	s.pending = false
	s.needSeek = false
	s.pendingBound = 0
	s.pageIdx = 0
	s.entryIdx = 0
	s.node = node.Node{}
	s.key = nil
	s.val = nil
	s.ptr = page.ValuePtr{}
	s.flags = 0
	s.rev = page.LegacyEntryRevision
	if keepFixedScratch {
		s.keyScratch = s.keyScratch[:0]
	} else if cap(s.keyScratch) > 4096 {
		s.keyScratch = nil
	} else {
		s.keyScratch = s.keyScratch[:0]
	}
}

type twigMergeState struct {
	active       bool
	reverse      bool
	strictLess   bool
	fixedScratch bool
	twigStackIdx int
	twigPageID   uint64
	twigNode     node.Node
	meta         node.TwigMetaView
	seekKeyBuf   []byte
	hasSeekKey   bool

	sources  [twigMergeSourceCount]twigMergeSource
	winner   int
	tiedMask uint8
	currRev  page.EntryRevision
}

func (st *twigMergeState) initFixedScratch(seekBuf []byte, keyBufs *[twigMergeSourceCount][page.PageSize]byte) {
	st.fixedScratch = true
	st.seekKeyBuf = seekBuf[:0]
	for i := range st.sources {
		st.sources[i].keyScratch = keyBufs[i][:0]
	}
	st.reset()
}

var twigMergePool = sync.Pool{
	New: func() any {
		return &twigMergeState{}
	},
}

func acquireTwigMergeState() *twigMergeState {
	st := twigMergePool.Get().(*twigMergeState)
	st.reset()
	return st
}

func releaseTwigMergeState(st *twigMergeState) {
	if st == nil {
		return
	}
	st.reset()
	twigMergePool.Put(st)
}

func (st *twigMergeState) reset() {
	st.active = false
	st.reverse = false
	st.strictLess = false
	st.twigStackIdx = -1
	st.twigPageID = 0
	st.twigNode = node.Node{}
	st.meta = node.TwigMetaView{}
	st.hasSeekKey = false
	if st.fixedScratch {
		st.seekKeyBuf = st.seekKeyBuf[:0]
	} else if cap(st.seekKeyBuf) > 4096 {
		st.seekKeyBuf = nil
	} else {
		st.seekKeyBuf = st.seekKeyBuf[:0]
	}
	for i := range st.sources {
		st.sources[i].reset(st.fixedScratch)
	}
	st.winner = -1
	st.tiedMask = 0
	st.currRev = page.LegacyEntryRevision
}

func (it *Iterator) releaseTwigMerge() {
	if it != nil && it.twig != nil {
		if it.owned || it.twig == it.ownedTwig {
			it.twig.reset()
		} else {
			releaseTwigMergeState(it.twig)
		}
		it.twig = nil
	}
}

// readTwigLeafPage loads a 4 KiB leaf-log page into dst (len 0, cap PageSize),
// honoring boundedLeafReader, ReadAheadSession, and checksum verification.
func (it *Iterator) readTwigLeafPage(ptr page.LeafLogPtr, dst []byte) (node.Node, error) {
	if it.owned {
		if it.boundedLeafReader == nil {
			return node.Node{}, ErrOwnedIteratorLeafReader
		}
		data, err := it.boundedLeafReader(ptr, dst[:0])
		if err != nil {
			return node.Node{}, err
		}
		if !aliasesFixedLeafLogScratch(data, dst) {
			return node.Node{}, ErrOwnedIteratorLeafReader
		}
		return validateLeafLogNode(data, ptr, it.tree.shouldVerifyLeafRefChecksum(), true)
	}
	if it.tree.leafLogToState != nil || it.tree.leafLogToReader != nil {
		var (
			data    []byte
			usedDst bool
			state   LeafLogPageReadState
			err     error
		)
		if it.tree.leafLogReadAhead != nil {
			if it.leafSession == nil {
				it.leafSession = it.tree.leafLogReadAhead.NewLeafLogReadAheadSession()
			}
			data, usedDst, state, err = it.leafSession.ReadLeafLogPageUnsafeToWithState(ptr, dst[:0])
		} else if it.tree.leafLogToState != nil {
			data, usedDst, state, err = it.tree.leafLogToState.ReadLeafLogPageUnsafeToWithState(ptr, dst[:0])
		} else {
			data, usedDst, err = it.tree.leafLogToReader.ReadLeafLogPageUnsafeTo(ptr, dst[:0])
		}
		if err != nil {
			return node.Node{}, err
		}
		// Copy into the source's dedicated 4 KiB pageBuf when the reader
		// returned a view into a shared/reused session frame buffer (e.g.
		// snapshot frame reuse in ReadAheadWindow) so sibling merge sources
		// never alias or clobber each other's pages.
		if !usedDst {
			data = append(dst[:0], data...)
		}
		var n node.Node
		verifiedNow, err := validateLeafLogNodeIntoWithState(&n, data, ptr, it.tree.shouldVerifyLeafRefChecksum(), true, state)
		if err != nil {
			return node.Node{}, err
		}
		if verifiedNow && state.RecordChecksumVerified && state.CacheEntryPresent {
			it.tree.markLeafLogPageChecksumVerified(ptr)
		}
		return n, nil
	}
	if it.vlogAppender != nil {
		data, err := it.vlogAppender.ReadUnsafeAppend(ptr.ValuePtr(), dst[:0])
		if err != nil {
			return node.Node{}, err
		}
		return validateLeafLogNode(data, ptr, it.tree.shouldVerifyLeafRefChecksum(), true)
	}
	n, err := it.tree.loadChildRefView(page.LeafLogChildRef(ptr), it.verifyAlways, true)
	if err != nil {
		return node.Node{}, err
	}
	copied := append(dst[:0], n.Data()...)
	return node.NewNodeView(copied), nil
}

func (st *twigMergeState) attachSourceScratch(s *twigMergeSource) {
	if st.fixedScratch {
		s.node.SetFixedKeyScratch(s.keyScratch)
		return
	}
	if cap(s.keyScratch) == 0 {
		s.keyScratch = make([]byte, 0, 256)
	}
	s.node.SetKeyScratch(s.keyScratch)
}

func (st *twigMergeState) loadSourceEntry(s *twigMergeSource) error {
	k, v, ptr, flags, rev, err := s.node.GetLeafEntryViewWithRevision(uint16(s.entryIdx))
	if err != nil {
		return err
	}
	s.key = k
	s.val = v
	s.ptr = ptr
	s.flags = flags
	s.rev = rev
	s.valid = true
	return nil
}

func (st *twigMergeState) loadBaseForward(loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error), startChild int, seekKey []byte) error {
	s := &st.sources[0]
	s.valid = false
	s.pending = false
	count := int(st.twigNode.Count())
	for c := startChild; c < count; c++ {
		childRef, err := st.twigNode.GetInternalChildRef(uint16(c))
		if err != nil {
			return err
		}
		if childRef.Kind != page.ChildRefLeafLog {
			return node.ErrInvalidType
		}
		n, err := loadLeaf(childRef.Log, s.pageBuf[:0])
		if err != nil {
			return err
		}
		s.node = n
		st.attachSourceScratch(s)
		s.pageIdx = c
		if seekKey != nil && c == startChild {
			idx, _, err := s.node.SearchLeaf(seekKey)
			if err != nil {
				return err
			}
			s.entryIdx = int(idx)
		} else {
			s.entryIdx = 0
		}
		if s.entryIdx < int(s.node.Count()) {
			return st.loadSourceEntry(s)
		}
	}
	return nil
}

func (st *twigMergeState) loadBaseReverse(loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error), startChild int, targetKey []byte, strictLess bool) error {
	s := &st.sources[0]
	s.valid = false
	s.pending = false
	for c := startChild; c >= 0; c-- {
		childRef, err := st.twigNode.GetInternalChildRef(uint16(c))
		if err != nil {
			return err
		}
		if childRef.Kind != page.ChildRefLeafLog {
			return node.ErrInvalidType
		}
		n, err := loadLeaf(childRef.Log, s.pageBuf[:0])
		if err != nil {
			return err
		}
		s.node = n
		st.attachSourceScratch(s)
		s.pageIdx = c
		cnt := int(s.node.Count())
		if cnt == 0 {
			continue
		}
		if targetKey != nil && c == startChild {
			idx, found, err := s.node.SearchLeaf(targetKey)
			if err != nil {
				return err
			}
			if found && !strictLess {
				s.entryIdx = int(idx)
			} else {
				s.entryIdx = int(idx) - 1
			}
		} else {
			s.entryIdx = cnt - 1
		}
		if s.entryIdx >= 0 {
			return st.loadSourceEntry(s)
		}
	}
	return nil
}

func (st *twigMergeState) materializeDeltaForward(r int, loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error)) error {
	s := &st.sources[1+r]
	runPages := st.meta.RunPages(r)
	for s.pageIdx < runPages {
		desc := st.meta.Desc(r, s.pageIdx)
		n, err := loadLeaf(desc.Ptr, s.pageBuf[:0])
		if err != nil {
			return err
		}
		s.node = n
		st.attachSourceScratch(s)
		if s.needSeek {
			idx, _, err := s.node.SearchLeaf(st.seekKeyBuf)
			if err != nil {
				return err
			}
			s.entryIdx = int(idx)
		} else {
			s.entryIdx = 0
		}
		if s.entryIdx < int(s.node.Count()) {
			s.needSeek = false
			s.pending = false
			return st.loadSourceEntry(s)
		}
		s.pageIdx++
		if s.pageIdx < runPages {
			s.pending = true
			s.pendingBound = st.meta.Desc(r, s.pageIdx).FirstChild
			if st.sources[0].valid && int(s.pendingBound) > st.sources[0].pageIdx {
				s.valid = false
				return nil
			}
		}
	}
	s.pending = false
	s.valid = false
	return nil
}

func (st *twigMergeState) materializeDeltaReverse(r int, loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error)) error {
	s := &st.sources[1+r]
	for s.pageIdx >= 0 {
		desc := st.meta.Desc(r, s.pageIdx)
		n, err := loadLeaf(desc.Ptr, s.pageBuf[:0])
		if err != nil {
			return err
		}
		s.node = n
		st.attachSourceScratch(s)
		cnt := int(s.node.Count())
		if cnt > 0 {
			if s.needSeek {
				idx, found, err := s.node.SearchLeaf(st.seekKeyBuf)
				if err != nil {
					return err
				}
				if found && !st.strictLess {
					s.entryIdx = int(idx)
				} else {
					s.entryIdx = int(idx) - 1
				}
			} else {
				s.entryIdx = cnt - 1
			}
			if s.entryIdx >= 0 {
				s.needSeek = false
				s.pending = false
				return st.loadSourceEntry(s)
			}
		}
		s.pageIdx--
		if s.pageIdx >= 0 {
			s.pending = true
			s.pendingBound = st.meta.Desc(r, s.pageIdx).LastChild
			if st.sources[0].valid && int(s.pendingBound) < st.sources[0].pageIdx {
				s.valid = false
				return nil
			}
		}
	}
	s.pending = false
	s.valid = false
	return nil
}

func (st *twigMergeState) initForward(
	twigNode node.Node,
	twigPageID uint64,
	twigStackIdx int,
	meta node.TwigMetaView,
	seekKey []byte,
	startChild int,
	loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error),
) error {
	st.reset()
	st.active = true
	st.reverse = false
	st.twigStackIdx = twigStackIdx
	st.twigPageID = twigPageID
	st.twigNode = twigNode
	st.meta = meta
	if seekKey != nil {
		if st.fixedScratch && len(seekKey) > cap(st.seekKeyBuf) {
			return node.ErrCorruptedNode
		}
		st.seekKeyBuf = append(st.seekKeyBuf[:0], seekKey...)
		st.hasSeekKey = true
	}

	if err := st.loadBaseForward(loadLeaf, startChild, seekKey); err != nil {
		return err
	}
	for r := 0; r < node.TwigMetaRunCount; r++ {
		runPages := meta.RunPages(r)
		if runPages == 0 {
			continue
		}
		lo := 0
		if seekKey != nil {
			lo = meta.FindFirstPageAtOrAfterChild(r, uint16(startChild))
		}
		if lo >= runPages {
			continue
		}
		s := &st.sources[1+r]
		s.pageIdx = lo
		s.pending = true
		s.needSeek = seekKey != nil
		s.pendingBound = meta.Desc(r, lo).FirstChild
	}
	return nil
}

func (st *twigMergeState) initReverse(
	twigNode node.Node,
	twigPageID uint64,
	twigStackIdx int,
	meta node.TwigMetaView,
	targetKey []byte,
	strictLess bool,
	loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error),
) error {
	st.reset()
	st.active = true
	st.reverse = true
	st.strictLess = strictLess
	st.twigStackIdx = twigStackIdx
	st.twigPageID = twigPageID
	st.twigNode = twigNode
	st.meta = meta
	if targetKey != nil {
		if st.fixedScratch && len(targetKey) > cap(st.seekKeyBuf) {
			return node.ErrCorruptedNode
		}
		st.seekKeyBuf = append(st.seekKeyBuf[:0], targetKey...)
		st.hasSeekKey = true
	}
	startChild := int(twigNode.Count()) - 1
	if targetKey != nil {
		idx, _ := twigNode.SearchInternal(targetKey)
		startChild = int(idx)
	}
	if startChild < 0 {
		return nil
	}
	if err := st.loadBaseReverse(loadLeaf, startChild, targetKey, strictLess); err != nil {
		return err
	}
	for r := 0; r < node.TwigMetaRunCount; r++ {
		runPages := meta.RunPages(r)
		if runPages == 0 {
			continue
		}
		hi := runPages - 1
		if targetKey != nil {
			hi = meta.FindLastPageAtOrBeforeChild(r, uint16(startChild))
		}
		if hi < 0 {
			continue
		}
		s := &st.sources[1+r]
		s.pageIdx = hi
		s.pending = true
		s.needSeek = targetKey != nil
		s.pendingBound = meta.Desc(r, hi).LastChild
	}
	return nil
}

func (st *twigMergeState) advanceTied(loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error)) error {
	mask := st.tiedMask
	st.winner = -1
	st.tiedMask = 0
	if mask == 0 {
		return nil
	}
	if !st.reverse {
		if mask&1 != 0 {
			s := &st.sources[0]
			s.entryIdx++
			if s.entryIdx < int(s.node.Count()) {
				if err := st.loadSourceEntry(s); err != nil {
					return err
				}
			} else {
				if err := st.loadBaseForward(loadLeaf, s.pageIdx+1, nil); err != nil {
					return err
				}
			}
		}
		for r := 0; r < node.TwigMetaRunCount; r++ {
			if mask&(1<<uint(1+r)) == 0 {
				continue
			}
			s := &st.sources[1+r]
			s.entryIdx++
			if s.entryIdx < int(s.node.Count()) {
				if err := st.loadSourceEntry(s); err != nil {
					return err
				}
			} else {
				s.pageIdx++
				if s.pageIdx < st.meta.RunPages(r) {
					s.valid = false
					s.pending = true
					s.needSeek = false
					s.pendingBound = st.meta.Desc(r, s.pageIdx).FirstChild
				} else {
					s.valid = false
					s.pending = false
				}
			}
		}
		return nil
	}
	// Reverse direction.
	if mask&1 != 0 {
		s := &st.sources[0]
		s.entryIdx--
		if s.entryIdx >= 0 {
			if err := st.loadSourceEntry(s); err != nil {
				return err
			}
		} else {
			if err := st.loadBaseReverse(loadLeaf, s.pageIdx-1, nil, false); err != nil {
				return err
			}
		}
	}
	for r := 0; r < node.TwigMetaRunCount; r++ {
		if mask&(1<<uint(1+r)) == 0 {
			continue
		}
		s := &st.sources[1+r]
		s.entryIdx--
		if s.entryIdx >= 0 {
			if err := st.loadSourceEntry(s); err != nil {
				return err
			}
		} else {
			s.pageIdx--
			if s.pageIdx >= 0 {
				s.valid = false
				s.pending = true
				s.needSeek = false
				s.pendingBound = st.meta.Desc(r, s.pageIdx).LastChild
			} else {
				s.valid = false
				s.pending = false
			}
		}
	}
	return nil
}

// selectNext finds the next live (or tombstone if includeTombstones) entry in
// the current dirty twig. Returns ok=false when the twig is exhausted.
func (st *twigMergeState) selectNext(includeTombstones bool, loadLeaf func(page.LeafLogPtr, []byte) (node.Node, error)) (ok bool, err error) {
	for {
		// Materialize any deferred delta runs that can now beat or tie base.
		baseValid := st.sources[0].valid
		baseChild := st.sources[0].pageIdx
		for r := 0; r < node.TwigMetaRunCount; r++ {
			s := &st.sources[1+r]
			if !s.pending {
				continue
			}
			if !st.reverse {
				if !baseValid || int(s.pendingBound) <= baseChild {
					if err := st.materializeDeltaForward(r, loadLeaf); err != nil {
						return false, err
					}
				}
			} else {
				if !baseValid || int(s.pendingBound) >= baseChild {
					if err := st.materializeDeltaReverse(r, loadLeaf); err != nil {
						return false, err
					}
				}
			}
		}

		winner := -1
		var winKey []byte
		var mask uint8
		for i := 0; i < twigMergeSourceCount; i++ {
			if !st.sources[i].valid {
				continue
			}
			if winner < 0 {
				winner = i
				winKey = st.sources[i].key
				mask = 1 << uint(i)
				continue
			}
			cmp := compareTreeKey(st.sources[i].key, winKey)
			if !st.reverse {
				if cmp < 0 {
					winner = i
					winKey = st.sources[i].key
					mask = 1 << uint(i)
				} else if cmp == 0 {
					// Higher source index i has higher precedence (run3 > run2 > run1 > run0 > base).
					winner = i
					mask |= 1 << uint(i)
				}
			} else {
				if cmp > 0 {
					winner = i
					winKey = st.sources[i].key
					mask = 1 << uint(i)
				} else if cmp == 0 {
					winner = i
					mask |= 1 << uint(i)
				}
			}
		}

		if winner < 0 {
			st.winner = -1
			st.tiedMask = 0
			return false, nil
		}
		st.winner = winner
		st.tiedMask = mask

		if !includeTombstones && st.sources[winner].flags&node.FlagTombstone != 0 {
			if err := st.advanceTied(loadLeaf); err != nil {
				return false, err
			}
			continue
		}
		return true, nil
	}
}

func (it *Iterator) enterDirtyTwigForward(seekKey []byte, startChild int) {
	twigStackIdx := len(it.stack) - 1
	top := &it.stack[twigStackIdx]
	meta, err := it.tree.loadTwigMetaView(top.Node.InternalTwigMetaPageID(), it.verifyAlways, false)
	if err != nil {
		it.err = err
		it.valid = false
		return
	}
	var st *twigMergeState
	if it.owned {
		if it.ownedTwig == nil {
			it.err = node.ErrCorruptedNode
			it.valid = false
			return
		}
		st = it.ownedTwig
	} else {
		st = acquireTwigMergeState()
	}
	it.twig = st
	if err := st.initForward(top.Node, top.PageID, twigStackIdx, meta, seekKey, startChild, it.readTwigLeafPage); err != nil {
		it.releaseTwigMerge()
		it.err = err
		it.valid = false
		return
	}
	it.twigLoadWinner()
}

func (it *Iterator) enterDirtyTwigReverse(targetKey []byte, strictLess bool) {
	twigStackIdx := len(it.stack) - 1
	top := &it.stack[twigStackIdx]
	meta, err := it.tree.loadTwigMetaView(top.Node.InternalTwigMetaPageID(), it.verifyAlways, false)
	if err != nil {
		it.err = err
		it.valid = false
		return
	}
	var st *twigMergeState
	if it.owned {
		if it.ownedTwig == nil {
			it.err = node.ErrCorruptedNode
			it.valid = false
			return
		}
		st = it.ownedTwig
	} else {
		st = acquireTwigMergeState()
	}
	it.twig = st
	if err := st.initReverse(top.Node, top.PageID, twigStackIdx, meta, targetKey, strictLess, it.readTwigLeafPage); err != nil {
		it.releaseTwigMerge()
		it.err = err
		it.valid = false
		return
	}
	it.twigLoadWinner()
}

func (it *Iterator) twigLoadWinner() {
	st := it.twig
	ok, err := st.selectNext(it.includeTombstones, it.readTwigLeafPage)
	if err != nil {
		it.releaseTwigMerge()
		it.err = err
		it.valid = false
		return
	}
	if !ok {
		twigStackIdx := st.twigStackIdx
		twigCount := int(st.twigNode.Count())
		reverse := st.reverse
		it.releaseTwigMerge()
		// Exhausted this dirty twig; unwind to sibling twig.
		it.stack = it.stack[:twigStackIdx+1]
		if !reverse {
			it.stack[twigStackIdx].Index = twigCount
			it.stepForward()
		} else {
			it.stack[twigStackIdx].Index = 0
			it.stepBackward()
		}
		return
	}
	w := &st.sources[st.winner]
	if !st.reverse && it.end != nil && compareTreeKey(w.key, it.end) >= 0 {
		it.releaseTwigMerge()
		it.valid = false
		return
	}
	if st.reverse && it.start != nil && compareTreeKey(w.key, it.start) < 0 {
		it.releaseTwigMerge()
		it.valid = false
		return
	}
	it.currKey = w.key
	it.flags = w.flags
	it.currPtr = w.ptr
	it.ptrOK = true
	if w.flags&node.FlagTombstone != 0 {
		it.currVal = nil
		it.valOK = true
	} else if w.flags&node.FlagPointer != 0 {
		it.currVal = nil
		it.valOK = it.mode == IteratorModeKeysOnly
	} else {
		it.currVal = w.val
		it.valOK = true
	}
	st.currRev = w.rev
	it.valid = true
}

func (it *Iterator) twigAdvance() {
	st := it.twig
	if st == nil || !st.active {
		it.valid = false
		return
	}
	if err := st.advanceTied(it.readTwigLeafPage); err != nil {
		it.releaseTwigMerge()
		it.err = err
		it.valid = false
		return
	}
	it.twigLoadWinner()
}

// countDirtyTwigInRange counts live (non-tombstone) entries in [start, end)
// inside a single dirty height-1 twig for Tree.countRange.
func (t *Tree) countDirtyTwigInRange(
	ctx context.Context,
	twig *node.Node,
	start, end []byte,
	leftBounded, rightBounded bool,
	verify bool,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
	bounded bool,
	limit, maxScan int64,
	curCount int64,
) (int64, bool, error) {
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), verify, false)
	if err != nil {
		return curCount, false, err
	}
	loadLeaf := func(ptr page.LeafLogPtr, dst []byte) (node.Node, error) {
		if readLeaf != nil {
			data, err := readLeaf(ptr, dst[:0])
			if err != nil {
				return node.Node{}, err
			}
			if len(data) == page.PageSize && &data[0] != &dst[:page.PageSize][0] {
				copy(dst[:page.PageSize], data)
				data = dst[:page.PageSize]
			}
			return validateLeafLogNode(data, ptr, t.shouldVerifyLeafRefChecksum(), true)
		}
		var n node.Node
		if err := t.loadReadRefInto(&n, page.LeafLogChildRef(ptr), verify, nil, dst[:page.PageSize], nil, false); err != nil {
			return node.Node{}, err
		}
		if len(n.Data()) == page.PageSize && &n.Data()[0] != &dst[:page.PageSize][0] {
			copy(dst[:page.PageSize], n.Data())
			n = node.NewNodeView(dst[:page.PageSize])
		}
		return n, nil
	}

	st := acquireTwigMergeState()
	defer releaseTwigMergeState(st)

	var seekKey []byte
	startChild := 0
	if leftBounded && start != nil {
		seekKey = start
		idx, _ := twig.SearchInternal(start)
		startChild = int(idx)
	}
	if err := st.initForward(*twig, twig.PageID(), -1, meta, seekKey, startChild, loadLeaf); err != nil {
		return curCount, false, err
	}

	count := curCount
	var steps uint32
	for {
		ok, err := st.selectNext(false, loadLeaf)
		if err != nil {
			return count, false, err
		}
		if !ok {
			return count, false, nil
		}
		w := &st.sources[st.winner]
		if rightBounded && end != nil && compareTreeKey(w.key, end) >= 0 {
			return count, false, nil
		}
		var done bool
		count, done, err = addRangeCount(count, 1, limit, maxScan)
		if err != nil || done {
			return count, done, err
		}
		steps++
		if ctx != nil && (steps&63) == 0 {
			if err := ctx.Err(); err != nil {
				return count, false, err
			}
		}
		if err := st.advanceTied(loadLeaf); err != nil {
			return count, false, err
		}
	}
}
