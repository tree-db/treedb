package db

import (
	"errors"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

type unsafeAppendReader interface {
	ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error)
}

type unsafeAppendBatchReader interface {
	ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error)
}

type unsafeAppendBatchBoundedReader interface {
	ReadUnsafeAppendBatchBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, error)
}

type unsafeAppendBatchWindowReader interface {
	ReadUnsafeAppendBatchWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *valuelog.ReadAheadWindow) ([][]byte, error)
}

type unsafeToReader interface {
	ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error)
}

type unsafeToWindowReader interface {
	ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *valuelog.ReadAheadWindow) ([]byte, bool, error)
}

type readChecksumCapability interface {
	ReadChecksumEnabled() bool
}

// valueReader resolves value-log pointers for tree lookups/iterators.
type valueReader struct {
	vlogs                tree.ValueLogReader
	leafPageCache        *leafPageReadCache
	admitReadAheadMisses bool
}

func withReadAheadCacheAdmission(reader tree.ValueLogReader) tree.ValueLogReader {
	switch r := reader.(type) {
	case valueReader:
		r.admitReadAheadMisses = true
		return r
	case *valueReader:
		if r == nil {
			return reader
		}
		cp := *r
		cp.admitReadAheadMisses = true
		return &cp
	default:
		return reader
	}
}

type uncheckedLeafPageBatchScratch struct {
	valuePtrs   []page.ValuePtr
	missDst     [][]byte
	missIndexes []int
}

// ValueReaderForState returns a borrowed reader that resolves value-log pointers.
// The caller must keep the Snapshot or explicitly acquired Set supplying state
// alive through the last read. A shallow DB.State() result supplies no borrow.
func ValueReaderForState(state *DBState) tree.ValueLogReader {
	if state == nil {
		return nil
	}
	return newValueReader(state.ValueLogSet)
}

func newValueReader(vlogs tree.ValueLogReader) valueReader {
	return valueReader{vlogs: vlogs}
}

func (r *valueReader) reconfigure(vlogs tree.ValueLogReader, leafPageCache *leafPageReadCache) {
	if r == nil {
		return
	}
	r.vlogs = vlogs
	r.leafPageCache = leafPageCache
}

// appendReadBindings is used only while a private one-shot capture owns r's
// current backing. Every field comes directly from the same concrete pointer;
// no old reader, backing policy or interface-discovery result is cached.
func (r *valueReader) appendReadBindings() tree.AppendReadBindings {
	return tree.AppendReadBindings{
		Reader:        r,
		Appender:      r,
		Batcher:       r,
		ToReader:      r,
		LeafToReader:  r,
		LeafToState:   r,
		LeafView:      r,
		LeafViewState: r,
		VerifyMarker:  r,
	}
}

func (r valueReader) Read(ptr page.ValuePtr) ([]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	return r.vlogs.Read(ptr)
}

func (r valueReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	return r.vlogs.ReadUnsafe(ptr)
}

func (r valueReader) ReadChecksumEnabled() bool {
	if r.vlogs == nil {
		return true
	}
	if cap, ok := r.vlogs.(readChecksumCapability); ok {
		return cap.ReadChecksumEnabled()
	}
	return true
}

func (r valueReader) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	return r.ReadUnsafeToWithWindow(ptr, dst, nil)
}

func (r valueReader) ReadUnsafeToWithWindow(ptr page.ValuePtr, dst []byte, win *valuelog.ReadAheadWindow) ([]byte, bool, error) {
	if r.vlogs == nil {
		return nil, false, errors.New("treedb: missing value-log reader")
	}
	if win != nil {
		if toer, ok := r.vlogs.(unsafeToWindowReader); ok {
			return toer.ReadUnsafeToWithWindow(ptr, dst, win)
		}
	}
	if toer, ok := r.vlogs.(unsafeToReader); ok {
		return toer.ReadUnsafeTo(ptr, dst)
	}
	val, err := r.vlogs.ReadUnsafe(ptr)
	if err != nil {
		return nil, false, err
	}
	return val, false, nil
}

func (r valueReader) ReadLeafLogPageUnsafeTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, error) {
	val, usedDst, _, err := r.ReadLeafLogPageUnsafeToWithState(ptr, dst)
	return val, usedDst, err
}

func (r valueReader) ReadLeafLogPageUnsafeToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, tree.LeafLogPageReadState, error) {
	return r.ReadLeafLogPageUnsafeToWithStateAndWindow(ptr, dst, nil)
}

func (r valueReader) ReadLeafLogPageUnsafeToWithStateAndWindow(ptr page.LeafLogPtr, dst []byte, win *valuelog.ReadAheadWindow) ([]byte, bool, tree.LeafLogPageReadState, error) {
	return r.readLeafLogPageUnsafeToWithStateAndWindow(ptr, dst, win, true)
}

func (r valueReader) readLeafLogPageUnsafeToWithStateAndWindow(ptr page.LeafLogPtr, dst []byte, win *valuelog.ReadAheadWindow, admitOnMiss bool) ([]byte, bool, tree.LeafLogPageReadState, error) {
	if r.vlogs == nil {
		return nil, false, tree.LeafLogPageReadState{}, errors.New("treedb: missing value-log reader")
	}
	if r.leafPageCache != nil && cap(dst) >= page.PageSize {
		var (
			val     []byte
			usedDst bool
			state   leafPageReadCacheState
			ok      bool
		)
		if admitOnMiss {
			val, usedDst, state, ok = r.leafPageCache.getToWithState(ptr, dst)
		} else {
			val, usedDst, state, ok = r.leafPageCache.peekToWithState(ptr, dst)
		}
		if ok {
			return val, usedDst, tree.LeafLogPageReadState{RecordChecksumVerified: state.RecordChecksumVerified, CacheEntryPresent: state.CacheEntryPresent, PageChecksumVerified: state.PageChecksumVerified}, nil
		}
	}
	val, usedDst, err := r.ReadUnsafeToWithWindow(ptr.ValuePtr(), dst, win)
	if err != nil {
		return nil, false, tree.LeafLogPageReadState{}, err
	}
	recordChecksumVerified := r.ReadChecksumEnabled()
	cacheEntryPresent := false
	if admitOnMiss && r.leafPageCache != nil && cap(dst) >= page.PageSize && len(val) == page.PageSize {
		cacheEntryPresent = r.leafPageCache.storeReadMiss(ptr, val, recordChecksumVerified)
	}
	return val, usedDst, tree.LeafLogPageReadState{RecordChecksumVerified: recordChecksumVerified, CacheEntryPresent: cacheEntryPresent}, nil
}

type leafLogReadAheadSession struct {
	reader      valueReader
	win         valuelog.ReadAheadWindow
	admitOnMiss bool
}

var leafLogReadAheadSessionPool = sync.Pool{
	New: func() any {
		return &leafLogReadAheadSession{}
	},
}

func (r valueReader) NewLeafLogReadAheadSession() tree.LeafLogReadAheadSession {
	s := leafLogReadAheadSessionPool.Get().(*leafLogReadAheadSession)
	s.reader = r
	s.admitOnMiss = r.admitReadAheadMisses
	s.win.Reset()
	if !s.admitOnMiss {
		s.win.EnableAdaptiveRamp()
	}
	if _, ok := r.vlogs.(snapshotLogs); ok {
		s.win.EnableSnapshotFrameReuse()
	}
	return s
}

func (s *leafLogReadAheadSession) ReadLeafLogPageUnsafeToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, tree.LeafLogPageReadState, error) {
	return s.reader.readLeafLogPageUnsafeToWithStateAndWindow(ptr, dst, &s.win, s.admitOnMiss)
}

func (s *leafLogReadAheadSession) Close() {
	if s == nil {
		return
	}
	s.reader = valueReader{}
	s.admitOnMiss = false
	s.win.Reset()
	leafLogReadAheadSessionPool.Put(s)
}

// readLeafLogPagesUncheckedBatch resolves a one-pass run of outer leaves while
// preserving leaf-page cache hits. It is deliberately limited to unchecked
// readers: verified reads retain the per-page checksum state handled by
// ReadLeafLogPageUnsafeToWithState.
func (r valueReader) readLeafLogPagesUncheckedBatch(ptrs []page.LeafLogPtr, dst [][]byte, scratch *uncheckedLeafPageBatchScratch) ([][]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	if r.ReadChecksumEnabled() {
		return nil, errors.New("treedb: unchecked outer-leaf batch used with checksum verification enabled")
	}
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	if scratch == nil {
		scratch = &uncheckedLeafPageBatchScratch{}
	}
	scratch.valuePtrs = scratch.valuePtrs[:0]
	scratch.missDst = scratch.missDst[:0]
	scratch.missIndexes = scratch.missIndexes[:0]
	for i, ptr := range ptrs {
		if r.leafPageCache != nil && cap(dst[i]) >= page.PageSize {
			if val, _, _, ok := r.leafPageCache.peekToWithState(ptr, dst[i][:0]); ok {
				dst[i] = val
				continue
			}
		}
		scratch.valuePtrs = append(scratch.valuePtrs, ptr.ValuePtr())
		scratch.missDst = append(scratch.missDst, dst[i][:0])
		scratch.missIndexes = append(scratch.missIndexes, i)
	}
	if len(scratch.valuePtrs) == 0 {
		return dst, nil
	}
	values, err := r.ReadUnsafeAppendBatch(scratch.valuePtrs, scratch.missDst)
	if err != nil {
		return nil, err
	}
	for i, val := range values {
		index := scratch.missIndexes[i]
		dst[index] = val
	}
	return dst, nil
}

func (r valueReader) ReadLeafLogPageUnsafeView(ptr page.LeafLogPtr) ([]byte, tree.LeafLogPageViewLease, bool, error) {
	data, lease, ok, _, err := r.ReadLeafLogPageUnsafeViewWithState(ptr)
	return data, lease, ok, err
}

func (r valueReader) ReadLeafLogPageUnsafeViewWithState(ptr page.LeafLogPtr) ([]byte, tree.LeafLogPageViewLease, bool, tree.LeafLogPageReadState, error) {
	if r.vlogs == nil {
		return nil, nil, false, tree.LeafLogPageReadState{}, errors.New("treedb: missing value-log reader")
	}
	if r.leafPageCache == nil {
		return nil, nil, false, tree.LeafLogPageReadState{}, nil
	}
	data, release, state, ok := r.leafPageCache.getViewLockedWithState(ptr)
	return data, release, ok, tree.LeafLogPageReadState{RecordChecksumVerified: state.RecordChecksumVerified, CacheEntryPresent: state.CacheEntryPresent, PageChecksumVerified: state.PageChecksumVerified}, nil
}

func (r valueReader) MarkLeafLogPageChecksumVerified(ptr page.LeafLogPtr) {
	if r.leafPageCache == nil {
		return
	}
	r.leafPageCache.markPageChecksumVerified(ptr)
}

func (r valueReader) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	if appender, ok := r.vlogs.(unsafeAppendReader); ok {
		return appender.ReadUnsafeAppend(ptr, dst)
	}
	val, err := r.vlogs.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	return append(dst[:0], val...), nil
}

func (r valueReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	return r.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
}

func (r valueReader) ReadUnsafeAppendBatchBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	if appender, ok := r.vlogs.(unsafeAppendBatchBoundedReader); ok {
		return appender.ReadUnsafeAppendBatchBounded(ptrs, dst, maxDecodedBytes)
	}
	if maxDecodedBytes <= 0 {
		return r.ReadUnsafeAppendBatchWithWindow(ptrs, dst, nil)
	}
	if len(ptrs) == 0 {
		return dst[:0], nil
	}
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	decodedBytes := 0
	for i := range ptrs {
		if i >= 2 && decodedBytes >= maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		val, err := r.ReadUnsafeAppend(ptrs[i], dst[i][:0])
		if err != nil {
			return nil, err
		}
		if i >= 2 && decodedBytes+len(val) > maxDecodedBytes {
			for j := i; j < len(dst); j++ {
				dst[j] = nil
			}
			return dst[:i], nil
		}
		dst[i] = val
		decodedBytes += len(val)
	}
	return dst, nil
}

func (r valueReader) ReadUnsafeAppendBatchWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *valuelog.ReadAheadWindow) ([][]byte, error) {
	if r.vlogs == nil {
		return nil, errors.New("treedb: missing value-log reader")
	}
	if win != nil {
		if appender, ok := r.vlogs.(unsafeAppendBatchWindowReader); ok {
			return appender.ReadUnsafeAppendBatchWithWindow(ptrs, dst, win)
		}
	}
	if appender, ok := r.vlogs.(unsafeAppendBatchReader); ok {
		return appender.ReadUnsafeAppendBatch(ptrs, dst)
	}
	for i := range ptrs {
		val, err := r.vlogs.ReadUnsafe(ptrs[i])
		if err != nil {
			return nil, err
		}
		dst[i] = append(dst[i][:0], val...)
	}
	return dst, nil
}
