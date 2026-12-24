package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/atomicfile"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

const (
	leafGenerationRecordLengthIndexChunkBytes = 256 << 10
	leafGenerationRecordLengthIndexMagic      = "TLGI"
	leafGenerationRecordLengthIndexVersion    = 1
	leafGenerationRecordLengthIndexSuffix     = ".lenidx"
)

type leafGenerationRecordLengthIndex struct {
	offsets []uint32
	lengths []uint32
}

var leafGenerationRecordLengthIndexScanHook struct {
	mu sync.Mutex
	fn func(rawFileID uint32)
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
	return &leafGenerationRecordLengthIndex{
		offsets: append([]uint32(nil), idx.offsets...),
		lengths: append([]uint32(nil), idx.lengths...),
	}
}

func (idx *leafGenerationRecordLengthIndex) add(offset uint64, length uint32) bool {
	if idx == nil || length == 0 || offset > uint64(^uint32(0)) {
		return false
	}
	off32 := uint32(offset)
	n := len(idx.offsets)
	if n == 0 || idx.offsets[n-1] < off32 {
		idx.offsets = append(idx.offsets, off32)
		idx.lengths = append(idx.lengths, length)
		return true
	}
	i := sort.Search(n, func(i int) bool {
		return idx.offsets[i] >= off32
	})
	if i < n && idx.offsets[i] == off32 {
		if idx.lengths[i] == length {
			return false
		}
		idx.lengths[i] = length
		return true
	}
	idx.offsets = append(idx.offsets, 0)
	copy(idx.offsets[i+1:], idx.offsets[i:])
	idx.offsets[i] = off32
	idx.lengths = append(idx.lengths, 0)
	copy(idx.lengths[i+1:], idx.lengths[i:])
	idx.lengths[i] = length
	return true
}

func leafGenerationRecordLengthIndexPath(rootDir string, rawFileID uint32) string {
	if rootDir == "" || rawFileID == 0 {
		return ""
	}
	return leafGenerationFallbackPath(rootDir, rawFileID) + leafGenerationRecordLengthIndexSuffix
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
	const headerSize = 16
	buf := bytes.NewBuffer(make([]byte, 0, headerSize+count*8))
	buf.WriteString(leafGenerationRecordLengthIndexMagic)
	var hdr [12]byte
	binary.LittleEndian.PutUint32(hdr[0:4], leafGenerationRecordLengthIndexVersion)
	binary.LittleEndian.PutUint32(hdr[4:8], rawFileID)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(count))
	buf.Write(hdr[:])
	if idx != nil {
		for i := 0; i < count; i++ {
			if idx.lengths[i] == 0 {
				return fmt.Errorf("leaf generation record-length index: encode %q: zero length at entry %d", path, i)
			}
			var entry [8]byte
			binary.LittleEndian.PutUint32(entry[0:4], idx.offsets[i])
			binary.LittleEndian.PutUint32(entry[4:8], idx.lengths[i])
			buf.Write(entry[:])
		}
	}
	// .lenidx is a strictly advisory rebuildable cache: if lost or stale after a
	// crash, planning and reopen fall back to scanLeafGenerationRecordLengthIndexFromDisk.
	return atomicfile.WriteNoSync(path, buf.Bytes(), 0o600)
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

func (db *DB) noteLeafGenerationRecordLengthRaw(rawFileID uint32, offset uint64, recordLen uint32) {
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
	idx.add(offset, recordLen)
	db.leafGenerationRecordLengthMu.Unlock()
}

func (db *DB) noteLeafGenerationRecordLengthsBatch(ptrs []page.LeafLogPtr, fallbackRecordLen uint32) {
	if db == nil || len(ptrs) == 0 {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	var lastFileID uint32
	var lastIdx *leafGenerationRecordLengthIndex
	for _, ptr := range ptrs {
		if ptr.FileID == 0 {
			continue
		}
		recordLen := ptr.RecordLength()
		if recordLen == 0 {
			recordLen = fallbackRecordLen
		}
		if recordLen == 0 {
			continue
		}
		if ptr.FileID != lastFileID || lastIdx == nil {
			lastIdx = db.leafGenerationRecordLengthByFile[ptr.FileID]
			if lastIdx == nil {
				lastIdx = &leafGenerationRecordLengthIndex{}
				db.leafGenerationRecordLengthByFile[ptr.FileID] = lastIdx
			}
			lastFileID = ptr.FileID
		}
		lastIdx.add(ptr.Offset, recordLen)
	}
	db.leafGenerationRecordLengthMu.Unlock()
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
	db.noteLeafGenerationRecordLengthRaw(rawFileID, ptr.Offset, recordLen)
}

func (db *DB) NoteLeafGenerationRecordLengths(ptrs []page.ValuePtr) {
	if db == nil || len(ptrs) == 0 {
		return
	}
	db.leafGenerationRecordLengthMu.Lock()
	if db.leafGenerationRecordLengthByFile == nil {
		db.leafGenerationRecordLengthByFile = make(map[uint32]*leafGenerationRecordLengthIndex)
	}
	var lastFileID uint32
	var lastIdx *leafGenerationRecordLengthIndex
	for _, ptr := range ptrs {
		if ptr.FileID == 0 {
			continue
		}
		recordLen := page.ValuePtrRecordLength(ptr)
		if recordLen == 0 {
			continue
		}
		rawFileID, ok := rawLeafGenerationFileID(ptr.FileID)
		if !ok || rawFileID == 0 {
			continue
		}
		if rawFileID != lastFileID || lastIdx == nil {
			lastIdx = db.leafGenerationRecordLengthByFile[rawFileID]
			if lastIdx == nil {
				lastIdx = &leafGenerationRecordLengthIndex{}
				db.leafGenerationRecordLengthByFile[rawFileID] = lastIdx
			}
			lastFileID = rawFileID
		}
		lastIdx.add(ptr.Offset, recordLen)
	}
	db.leafGenerationRecordLengthMu.Unlock()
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
	if seg == nil || seg.File == nil {
		return &leafGenerationRecordLengthIndex{}, nil
	}
	if seg.ID != 0 {
		runLeafGenerationRecordLengthIndexScanHook(page.ValueLogSegmentID(seg.ID))
	}
	size := fileSize(seg)
	if seg.File != nil {
		if info, err := seg.File.Stat(); err == nil && info.Size() > 0 {
			size = info.Size()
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
		return &leafGenerationRecordLengthIndex{}, nil
	}
	if size < int64(valuelog.HeaderSize) {
		if isCommitted != nil {
			committed, checkErr := isCommitted(0, size)
			if isTransientLeafGenerationExtentCheckErr(checkErr) {
				return nil, checkErr
			}
			if checkErr == nil && !committed {
				return &leafGenerationRecordLengthIndex{}, nil
			}
		}
		return nil, fmt.Errorf("leaf generation plan: truncated header at %s offset=0", seg.Path)
	}
	buf := make([]byte, leafGenerationRecordLengthIndexChunkBytes)
	estimated := int(size / 2048)
	if estimated < 16 {
		estimated = 16
	}
	idx := &leafGenerationRecordLengthIndex{
		offsets: make([]uint32, 0, estimated),
		lengths: make([]uint32, 0, estimated),
	}
	var off int64
	for off = int64(0); off+int64(valuelog.HeaderSize) <= size; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		toRead := int64(len(buf))
		if remaining := size - off; remaining < toRead {
			toRead = remaining
		}
		n, err := seg.File.ReadAt(buf[:toRead], off)
		if err != nil && n == 0 {
			return nil, err
		}
		if n < valuelog.HeaderSize {
			break
		}
		chunkAdvanced := int64(0)
		for pos := 0; pos+valuelog.HeaderSize <= n; {
			header := buf[pos : pos+valuelog.HeaderSize]
			if header[4] != valuelog.Version {
				return nil, fmt.Errorf("leaf generation plan: invalid value-log version at %s offset=%d", seg.Path, off+int64(pos))
			}
			bodyLen := int64(binary.LittleEndian.Uint32(header[16:20]))
			if bodyLen < int64(valuelog.FrameHeaderSize) {
				return nil, fmt.Errorf("leaf generation plan: invalid grouped leaf record body at %s offset=%d", seg.Path, off+int64(pos))
			}
			recordSize := int64(valuelog.HeaderSize) + bodyLen
			recordOff := off + int64(pos)
			if bodyLen > size-recordOff-int64(valuelog.HeaderSize) {
				// A hard crash (e.g. SIGKILL) mid-write can leave an
				// unreferenced incomplete record at the tail of a leaf log
				// segment. Accept the clean prefix ONLY when a trusted
				// committed-extent check proves recordOff lies beyond all
				// committed leaf references; otherwise fail closed so sidecar
				// persistence retains the source corruption error.
				if isCommitted != nil {
					committed, checkErr := isCommitted(recordOff, size)
					if isTransientLeafGenerationExtentCheckErr(checkErr) {
						return nil, checkErr
					}
					if checkErr == nil && !committed {
						return idx, nil
					}
				}
				return nil, fmt.Errorf("leaf generation plan: record exceeds file size at %s offset=%d", seg.Path, recordOff)
			}
			idx.offsets = append(idx.offsets, uint32(recordOff+4))
			idx.lengths = append(idx.lengths, uint32(valuelog.HeaderSize-4)+uint32(bodyLen))
			nextPos := pos + int(recordSize)
			if nextPos > n {
				off = recordOff + recordSize
				chunkAdvanced = -1
				break
			}
			pos = nextPos
			chunkAdvanced = int64(pos)
		}
		if chunkAdvanced >= 0 {
			if chunkAdvanced == 0 {
				break
			}
			off += chunkAdvanced
		}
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
	return idx, nil
}
