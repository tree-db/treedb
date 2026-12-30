package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	templ "treedb.dev/internal/template"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

const (
	// SystemDictEncodingInline stores raw dictionary bytes inline in
	// dict/bytes/<id> right after the 1-byte encoding tag.
	SystemDictEncodingInline byte = 0x00
	// SystemDictEncodingChunked stores a fixed metadata header in
	// dict/bytes/<id> and 2 KiB inline chunks in dict/chunk/<id>/<idx>.
	SystemDictEncodingChunked byte = 0x01
	// SystemDictChunkSize is the inline chunk size used when storing dictionaries
	// as inline entries in SystemRootPageID.
	SystemDictChunkSize = 2048
	// SystemDictChunkHeaderSize is: tag(1) + chunkCount(4) + totalLen(4) + sha256(32).
	SystemDictChunkHeaderSize = 1 + 4 + 4 + 32
	// MaxSystemDictBytes bounds inline/chunked dictionary allocation sizes to
	// guard against corrupt chunk headers triggering oversized allocations.
	MaxSystemDictBytes = 64 << 20

	// SystemValueLogLaneID is a dedicated ordinary value-log lane used when
	// system-tree entries opt into value-log pointer storage (dictID=0,
	// templateID=0 raw records) so system writers never contend with user lanes
	// or ReservedLeafLogLaneID.
	SystemValueLogLaneID uint32 = valuelog.SystemLaneID
)

// SystemKVOp describes a single key mutation in SystemRootPageID.
type SystemKVOp struct {
	Key       []byte
	Value     []byte
	ValuePtr  page.ValuePtr
	IsPointer bool
	Delete    bool
}

// SystemDictBytesKey returns the canonical system-tree key for dictID's payload
// header (inline bytes, chunked-inline header, or raw value-log pointer).
func SystemDictBytesKey(dictID uint64) []byte {
	buf := make([]byte, len("dict/bytes/")+8)
	copy(buf, "dict/bytes/")
	binary.BigEndian.PutUint64(buf[len("dict/bytes/"):], dictID)
	return buf
}

// SystemDictChunkKey returns the canonical system-tree key for chunk idx of dictID.
func SystemDictChunkKey(dictID uint64, chunkIdx uint32) []byte {
	buf := make([]byte, len("dict/chunk/")+8+1+4)
	copy(buf, "dict/chunk/")
	binary.BigEndian.PutUint64(buf[len("dict/chunk/"):], dictID)
	buf[len("dict/chunk/")+8] = '/'
	binary.BigEndian.PutUint32(buf[len("dict/chunk/")+9:], chunkIdx)
	return buf
}

// SystemTemplateDefKey returns the canonical system-tree key for templateID's
// definition payload (inline bytes, chunked-inline header, or raw value-log pointer).
func SystemTemplateDefKey(templateID uint64) []byte {
	buf := make([]byte, len("template/def/")+8)
	copy(buf, "template/def/")
	binary.BigEndian.PutUint64(buf[len("template/def/"):], templateID)
	return buf
}

// SystemTemplateDefChunkKey returns the canonical system-tree key for chunk idx
// of templateID's definition payload.
func SystemTemplateDefChunkKey(templateID uint64, chunkIdx uint32) []byte {
	buf := make([]byte, len("template/chunk/")+8+1+4)
	copy(buf, "template/chunk/")
	binary.BigEndian.PutUint64(buf[len("template/chunk/"):], templateID)
	buf[len("template/chunk/")+8] = '/'
	binary.BigEndian.PutUint32(buf[len("template/chunk/")+9:], chunkIdx)
	return buf
}

// SystemTemplateFPKey returns the canonical system-tree key for a template
// routing fingerprint's encoded candidate list.
func SystemTemplateFPKey(fp uint64) []byte {
	buf := make([]byte, len("template/fp/")+8)
	copy(buf, "template/fp/")
	binary.BigEndian.PutUint64(buf[len("template/fp/"):], fp)
	return buf
}

// EncodeSystemDictChunkHeader encodes the inline chunked dictionary header.
func EncodeSystemDictChunkHeader(chunkCount, totalLen uint32, sum [32]byte) []byte {
	buf := make([]byte, SystemDictChunkHeaderSize)
	buf[0] = SystemDictEncodingChunked
	binary.BigEndian.PutUint32(buf[1:5], chunkCount)
	binary.BigEndian.PutUint32(buf[5:9], totalLen)
	copy(buf[9:41], sum[:])
	return buf
}

// DecodeSystemDictChunkHeader decodes and validates an inline chunked
// dictionary header (including exact chunk-count geometry and bounded size).
func DecodeSystemDictChunkHeader(raw []byte) (chunkCount, totalLen uint32, sum [32]byte, err error) {
	if len(raw) != SystemDictChunkHeaderSize || raw[0] != SystemDictEncodingChunked {
		return 0, 0, sum, fmt.Errorf("treedb: invalid chunked system dict header (len=%d)", len(raw))
	}
	chunkCount = binary.BigEndian.Uint32(raw[1:5])
	totalLen = binary.BigEndian.Uint32(raw[5:9])
	copy(sum[:], raw[9:41])
	if totalLen > MaxSystemDictBytes {
		return 0, 0, sum, fmt.Errorf("treedb: system dict length %d exceeds max %d", totalLen, MaxSystemDictBytes)
	}
	var wantChunks uint32
	if totalLen > 0 {
		wantChunks = uint32((uint64(totalLen) + SystemDictChunkSize - 1) / SystemDictChunkSize)
	}
	if chunkCount != wantChunks {
		return 0, 0, sum, fmt.Errorf("treedb: invalid chunked system dict header (chunks=%d want=%d len=%d)", chunkCount, wantChunks, totalLen)
	}
	return chunkCount, totalLen, sum, nil
}

// CountSystemPrefix counts live keys in SystemRootPageID matching prefix.
func (db *DB) CountSystemPrefix(prefix []byte) (int, error) {
	if db == nil || db.closing.Load() {
		return 0, ErrClosed
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		return 0, ErrClosed
	}
	defer func() { _ = snap.Close() }()
	if snap.state == nil || snap.state.SystemRootPageID == 0 {
		return 0, nil
	}
	var end []byte
	if len(prefix) > 0 {
		end = append([]byte(nil), prefix...)
		for i := len(end) - 1; i >= 0; i-- {
			if end[i] != 0xFF {
				end[i]++
				end = end[:i+1]
				break
			}
			if i == 0 {
				end = nil
			}
		}
	}
	it := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID).Iterator(prefix, end)
	if it == nil {
		return 0, nil
	}
	defer func() { _ = it.Close() }()
	count := 0
	for ; it.Valid(); it.Next() {
		count++
	}
	if err := it.Error(); err != nil {
		return 0, err
	}
	return count, nil
}

// acquireSystemReadRootFallback safely pins the current generation alongside a
// coherent SystemRootPageID when AcquireSnapshot returned nil (early
// open/recovery before initialState is published, or reader-registry refusal
// on a live DB). Acquires db.mu.RLock -> db.idxMu.Lock matching canonical lock
// order. Callers MUST release idx with db.releaseIndexWithDrain(idx, false).
func (db *DB) acquireSystemReadRootFallback() (*indexGen, uint64, error) {
	db.mu.RLock()
	db.idxMu.Lock()
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		db.idxMu.Unlock()
		db.mu.RUnlock()
		return nil, 0, ErrClosed
	}
	var sysRoot uint64
	if state := db.state.Load(); state != nil {
		sysRoot = state.SystemRootPageID
	} else {
		sysRoot = db.meta.SystemRootPageID
	}
	idx.acquire()
	db.idxMu.Unlock()
	db.mu.RUnlock()
	return idx, sysRoot, nil
}

// GetSystem reads a value from SystemRootPageID (resolving both inline values
// and raw value-log pointers). Returns (nil, nil) when key is absent.
func (db *DB) GetSystem(key []byte) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if db.closing.Load() {
		return nil, ErrClosed
	}
	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		if snap.state == nil || snap.state.SystemRootPageID == 0 {
			return nil, nil
		}
		val, err := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID).Get(key)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return nil, nil
			}
			return nil, err
		}
		return append([]byte(nil), val...), nil
	}
	// Fallback when AcquireSnapshot returns nil (early open/recovery before
	// initialState is published, or reader-registry refusal on a live DB).
	// Retain a generation ref alongside a coherent root under db.mu -> db.idxMu
	// so concurrent vacuum retirement cannot unmap idx during traversal.
	idx, sysRoot, err := db.acquireSystemReadRootFallback()
	if err != nil {
		return nil, err
	}
	defer db.releaseIndexWithDrain(idx, false)
	if sysRoot == 0 {
		return nil, nil
	}
	var set *valuelog.Set
	if db.valueLogManager != nil {
		set = db.valueLogManager.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = db.valueLogManager.Release(set)
			}
		}()
	}
	reader := newValueReader(set)
	val, err := tree.New(idx.pager, reader, sysRoot).Get(key)
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return append([]byte(nil), val...), nil
}

// GetSystemEntry reads the raw LeafEntry (flags, inline value copy, or ValuePtr)
// for key from SystemRootPageID. Returns (zero, false, nil) when absent.
func (db *DB) GetSystemEntry(key []byte) (node.LeafEntry, bool, error) {
	if db == nil {
		return node.LeafEntry{}, false, ErrClosed
	}
	if db.closing.Load() {
		return node.LeafEntry{}, false, ErrClosed
	}
	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		if snap.state == nil || snap.state.SystemRootPageID == 0 {
			return node.LeafEntry{}, false, nil
		}
		entry, err := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID).GetEntry(key)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return node.LeafEntry{}, false, nil
			}
			return node.LeafEntry{}, false, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return node.LeafEntry{}, false, nil
		}
		if entry.Flags&node.FlagPointer == 0 && entry.Value != nil {
			entry.Value = append([]byte(nil), entry.Value...)
		}
		return entry, true, nil
	}
	// Early open/recovery fallback before initialState is published.
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		return node.LeafEntry{}, false, ErrClosed
	}
	db.mu.RLock()
	sysRoot := db.meta.SystemRootPageID
	db.mu.RUnlock()
	if sysRoot == 0 {
		return node.LeafEntry{}, false, nil
	}
	var set *valuelog.Set
	if db.valueLogManager != nil {
		set = db.valueLogManager.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = db.valueLogManager.Release(set)
			}
		}()
	}
	reader := newValueReader(set)
	entry, err := tree.New(idx.pager, reader, sysRoot).GetEntry(key)
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return node.LeafEntry{}, false, nil
		}
		return node.LeafEntry{}, false, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return node.LeafEntry{}, false, nil
	}
	if entry.Flags&node.FlagPointer == 0 && entry.Value != nil {
		entry.Value = append([]byte(nil), entry.Value...)
	}
	return entry, true, nil
}

// GetSystemEntryExactWithFixedScratch reads a persisted SystemRootPageID entry
// using caller-admitted fixed-page scratch. When SystemRootPageID stores outer
// leaves in leaf_vlog (FreshSystemPagerLeaves=false), it resolves them through
// a bounded, strictly non-dictionary (dictID=0) reader so dictionary lookups
// remain acyclic in every leaf-placement mode.
func (s *Snapshot) GetSystemEntryExactWithFixedScratch(key, keyScratch, leafScratch []byte) (node.LeafEntry, error) {
	var readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)
	if s != nil && s.state != nil && s.state.ValueLogSet != nil {
		readLeaf = func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
			vptr := ptr.ValuePtr()
			f := s.state.ValueLogSet.Files[vptr.FileID]
			if f == nil {
				return nil, valuelog.ErrFileNotFound
			}
			dictID, err := f.PreparedRecordDictionaryID(vptr)
			if err != nil {
				return nil, err
			}
			if dictID != 0 {
				return nil, fmt.Errorf("treedb: system outer leaf unexpectedly uses dict %d", dictID)
			}
			raw, usedDst, err := s.reader.ReadUnsafeTo(vptr, dst[:0])
			if err != nil {
				return nil, err
			}
			if usedDst {
				return raw, nil
			}
			if len(raw) > cap(dst) {
				return nil, fmt.Errorf("treedb: system outer leaf size %d exceeds scratch %d", len(raw), cap(dst))
			}
			out := dst[:len(raw)]
			copy(out, raw)
			return out, nil
		}
	}
	return s.GetSystemEntryExactWithFixedScratchAndLeafReader(key, keyScratch, leafScratch, readLeaf)
}

// GetSystemEntryExactWithFixedScratchAndLeafReader reads a persisted
// SystemRootPageID entry using caller-admitted fixed-page scratch and a
// caller-supplied bounded outer-leaf reader (such as dictdb's COW-admitted
// non-dictionary leaf reader).
func (s *Snapshot) GetSystemEntryExactWithFixedScratchAndLeafReader(key, keyScratch, leafScratch []byte, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, error) {
	if s == nil {
		return node.LeafEntry{}, ErrClosed
	}
	readStripe, err := s.beginRead()
	if err != nil {
		return node.LeafEntry{}, err
	}
	defer s.endRead(readStripe)
	if s.state == nil || s.state.SystemRootPageID == 0 {
		return node.LeafEntry{}, tree.ErrKeyNotFound
	}
	sysTree := tree.New(s.idx.pager, &s.reader, s.state.SystemRootPageID)
	return sysTree.GetEntryWithFixedScratch(key, keyScratch, leafScratch, readLeaf)
}

// LookupSystemDictBytes resolves dictionary bytes for dictID from
// SystemRootPageID (supporting direct inline, 2 KiB chunked inline, and raw
// value-log pointer entries) with an in-memory immutable cache.
func (db *DB) LookupSystemDictBytes(dictID uint64) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if dictID == 0 {
		return nil, valuelog.ErrMissingDict
	}
	if cached, ok := db.systemDictCache.Load(dictID); ok {
		return cached.([]byte), nil
	}
	epochBefore := db.systemMetaGCEpoch.Load()
	raw, err := db.loadSystemDictBytesUncached(dictID)
	if err != nil {
		return nil, err
	}
	db.systemMetaCacheMu.RLock()
	if db.systemMetaGCEpoch.Load() == epochBefore {
		actual, _ := db.systemDictCache.LoadOrStore(dictID, raw)
		db.systemMetaCacheMu.RUnlock()
		return actual.([]byte), nil
	}
	db.systemMetaCacheMu.RUnlock()
	return raw, nil
}

// LookupSystemDictBytesUncached resolves and validates dictionary bytes for
// dictID directly from a single snapshot of SystemRootPageID without consulting
// or populating systemDictCache. Publication identity validation uses this path
// so a warm cache cannot hide corrupted inline bytes or deleted chunks.
func (db *DB) LookupSystemDictBytesUncached(dictID uint64) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if dictID == 0 {
		return nil, valuelog.ErrMissingDict
	}
	return db.loadSystemDictBytesUncached(dictID)
}

func (db *DB) cacheSystemDictBytes(dictID uint64, dictBytes []byte) {
	if db == nil || dictID == 0 {
		return
	}
	cp := append([]byte(nil), dictBytes...)
	db.systemDictCache.LoadOrStore(dictID, cp)
}

func loadSystemDictBytesFromTree(tr *tree.Tree, readPtr func(page.ValuePtr) ([]byte, error), dictID uint64) ([]byte, error) {
	entry, err := tr.GetEntry(SystemDictBytesKey(dictID))
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return nil, fmt.Errorf("treedb: dict %d not found: %w", dictID, valuelog.ErrMissingDict)
		}
		return nil, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, fmt.Errorf("treedb: dict %d not found: %w", dictID, valuelog.ErrMissingDict)
	}
	if entry.Flags&node.FlagPointer != 0 {
		if readPtr == nil {
			return nil, fmt.Errorf("treedb: dict %d requires value log reader", dictID)
		}
		val, err := readPtr(entry.ValuePtr)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(val)
		if binary.BigEndian.Uint64(sum[:8]) != dictID {
			return nil, fmt.Errorf("treedb: dict %d pointer sha256 mismatch", dictID)
		}
		return append([]byte(nil), val...), nil
	}
	if len(entry.Value) == 0 {
		return nil, fmt.Errorf("treedb: dict %d empty inline entry", dictID)
	}
	switch entry.Value[0] {
	case SystemDictEncodingInline:
		out := append([]byte(nil), entry.Value[1:]...)
		sum := sha256.Sum256(out)
		if binary.BigEndian.Uint64(sum[:8]) != dictID {
			return nil, fmt.Errorf("treedb: dict %d inline sha256 mismatch", dictID)
		}
		return out, nil
	case SystemDictEncodingChunked:
		chunkCount, totalLen, wantSum, err := DecodeSystemDictChunkHeader(entry.Value)
		if err != nil {
			return nil, err
		}
		if binary.BigEndian.Uint64(wantSum[:8]) != dictID {
			return nil, fmt.Errorf("treedb: dict %d chunk header sha256 prefix mismatch", dictID)
		}
		out := make([]byte, 0, totalLen)
		for i := uint32(0); i < chunkCount; i++ {
			chunkEntry, err := tr.GetEntry(SystemDictChunkKey(dictID, i))
			if err != nil {
				return nil, fmt.Errorf("treedb: dict %d chunk %d/%d: %w", dictID, i, chunkCount, err)
			}
			if chunkEntry.Flags&(node.FlagTombstone|node.FlagPointer) != 0 {
				return nil, fmt.Errorf("treedb: dict %d chunk %d invalid flags %#x", dictID, i, chunkEntry.Flags)
			}
			out = append(out, chunkEntry.Value...)
		}
		if uint32(len(out)) != totalLen {
			return nil, fmt.Errorf("treedb: dict %d chunk length mismatch: got=%d want=%d", dictID, len(out), totalLen)
		}
		gotSum := sha256.Sum256(out)
		if gotSum != wantSum {
			return nil, fmt.Errorf("treedb: dict %d chunk sha256 mismatch", dictID)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("treedb: dict %d unsupported encoding tag %#x", dictID, entry.Value[0])
	}
}

func loadSystemDictBytesFromRoot(p *pager.Pager, vm *valuelog.Manager, sysRoot uint64, dictID uint64) ([]byte, error) {
	if dictID == 0 || sysRoot == 0 || p == nil {
		return nil, fmt.Errorf("treedb: dict %d not found: %w", dictID, valuelog.ErrMissingDict)
	}
	var set *valuelog.Set
	if vm != nil {
		set = vm.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = vm.Release(set)
			}
		}()
	}
	reader := newValueReader(set)
	tr := tree.New(p, reader, sysRoot)
	return loadSystemDictBytesFromTree(tr, reader.Read, dictID)
}

func (db *DB) loadSystemDictBytesUncached(dictID uint64) ([]byte, error) {
	if db.closing.Load() {
		return nil, ErrClosed
	}

	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		if snap.state == nil || snap.state.SystemRootPageID == 0 {
			return nil, fmt.Errorf("treedb: dict %d not found: %w", dictID, valuelog.ErrMissingDict)
		}
		tr := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
		return loadSystemDictBytesFromTree(tr, snap.reader.Read, dictID)
	}
	// Fallback when AcquireSnapshot returns nil (early open/recovery before
	// initialState is published, or reader-registry refusal on a live DB).
	idx, sysRoot, err := db.acquireSystemReadRootFallback()
	if err != nil {
		return nil, err
	}
	defer db.releaseIndexWithDrain(idx, false)
	return loadSystemDictBytesFromRoot(idx.pager, db.valueLogManager, sysRoot, dictID)
}

var (
	systemTemplateDefPrefix    = []byte("template/def/")
	systemTemplateDefPrefixEnd = []byte("template/def0") // '/' + 1 == '0'
)

func normalizeTemplateDecodeOptions(opts ValueLogOptions) templ.DecodeOptions {
	decodeOpts := opts.TemplateDecodeOptions
	if decodeOpts == (templ.DecodeOptions{}) {
		tcfg := templ.NormalizeConfig(opts.TemplateConfig)
		decodeOpts = templ.DecodeOptions{
			MaxGaps:         tcfg.MaxGaps,
			MaxDecodedBytes: tcfg.MaxDecodedBytes,
			DefCacheSize:    tcfg.DefCacheSize,
		}
	}
	return decodeOpts
}

func (db *DB) hasSystemTemplateDefs(p *pager.Pager, vm *valuelog.Manager) bool {
	if db == nil || p == nil {
		return false
	}
	db.mu.RLock()
	sysRoot := db.meta.SystemRootPageID
	db.mu.RUnlock()
	if sysRoot == 0 {
		return false
	}
	var set *valuelog.Set
	if vm != nil {
		set = vm.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = vm.Release(set)
			}
		}()
	}
	it := tree.New(p, newValueReader(set), sysRoot).Iterator(systemTemplateDefPrefix, systemTemplateDefPrefixEnd)
	if it == nil {
		return false
	}
	defer func() { _ = it.Close() }()
	return it.Valid()
}

// EnsureSystemTemplateLookup wires SystemRootPageID template decoding onto the
// value-log manager when no explicit TemplateLookup is installed yet.
func (db *DB) EnsureSystemTemplateLookup() {
	if db == nil || db.valueLogManager == nil {
		return
	}
	if db.valueLogManager.PreparedReadProfile().HasTemplateLookup {
		return
	}
	db.valueLogManager.SetTemplateLookup(db.LookupSystemTemplateDef, db.defaultTemplateDecodeOpts)
}

// HasSystemTemplateLookup reports whether the backend value-log manager has
// template definition decoding installed (either explicitly configured or
// auto-enabled because persisted template definitions exist in SystemRootPageID).
func (db *DB) HasSystemTemplateLookup() bool {
	if db == nil || db.valueLogManager == nil {
		return false
	}
	return db.valueLogManager.PreparedReadProfile().HasTemplateLookup
}

// LookupSystemTemplateDef resolves template definition bytes for templateID
// from SystemRootPageID (supporting direct inline, 2 KiB chunked inline, and
// raw value-log pointer entries) with an in-memory immutable cache.
func (db *DB) LookupSystemTemplateDef(templateID uint64) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if templateID == 0 {
		return nil, templ.ErrMissingTemplate
	}
	if cached, ok := db.systemTemplateCache.Load(templateID); ok {
		return cached.([]byte), nil
	}
	epochBefore := db.systemMetaGCEpoch.Load()
	raw, err := db.loadSystemTemplateDefUncached(templateID)
	if err != nil {
		return nil, err
	}
	db.systemMetaCacheMu.RLock()
	if db.systemMetaGCEpoch.Load() == epochBefore {
		actual, _ := db.systemTemplateCache.LoadOrStore(templateID, raw)
		db.systemMetaCacheMu.RUnlock()
		return actual.([]byte), nil
	}
	db.systemMetaCacheMu.RUnlock()
	return raw, nil
}

func (db *DB) loadSystemTemplateDefUncached(templateID uint64) ([]byte, error) {
	if db.closing.Load() {
		return nil, ErrClosed
	}
	loadFromTree := func(tr *tree.Tree, readPtr func(page.ValuePtr) ([]byte, error)) ([]byte, error) {
		entry, err := tr.GetEntry(SystemTemplateDefKey(templateID))
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return nil, templ.ErrMissingTemplate
			}
			return nil, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return nil, templ.ErrMissingTemplate
		}
		if entry.Flags&node.FlagPointer != 0 {
			if readPtr == nil {
				return nil, fmt.Errorf("treedb: template %d requires value log reader", templateID)
			}
			val, err := readPtr(entry.ValuePtr)
			if err != nil {
				return nil, err
			}
			return append([]byte(nil), val...), nil
		}
		if len(entry.Value) == 0 {
			return nil, fmt.Errorf("treedb: template %d empty inline entry", templateID)
		}
		switch entry.Value[0] {
		case SystemDictEncodingInline:
			return append([]byte(nil), entry.Value[1:]...), nil
		case SystemDictEncodingChunked:
			chunkCount, totalLen, wantSum, err := DecodeSystemDictChunkHeader(entry.Value)
			if err != nil {
				return nil, err
			}
			out := make([]byte, 0, totalLen)
			for i := uint32(0); i < chunkCount; i++ {
				chunkEntry, err := tr.GetEntry(SystemTemplateDefChunkKey(templateID, i))
				if err != nil {
					return nil, fmt.Errorf("treedb: template %d chunk %d/%d: %w", templateID, i, chunkCount, err)
				}
				if chunkEntry.Flags&(node.FlagTombstone|node.FlagPointer) != 0 {
					return nil, fmt.Errorf("treedb: template %d chunk %d invalid flags %#x", templateID, i, chunkEntry.Flags)
				}
				out = append(out, chunkEntry.Value...)
			}
			if uint32(len(out)) != totalLen {
				return nil, fmt.Errorf("treedb: template %d chunk length mismatch: got=%d want=%d", templateID, len(out), totalLen)
			}
			if sha256.Sum256(out) != wantSum {
				return nil, fmt.Errorf("treedb: template %d chunk sha256 mismatch", templateID)
			}
			return out, nil
		default:
			return nil, fmt.Errorf("treedb: template %d unsupported encoding tag %#x", templateID, entry.Value[0])
		}
	}

	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		if snap.state == nil || snap.state.SystemRootPageID == 0 {
			return nil, templ.ErrMissingTemplate
		}
		tr := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
		return loadFromTree(tr, snap.reader.Read)
	}
	idx, sysRoot, err := db.acquireSystemReadRootFallback()
	if err != nil {
		return nil, err
	}
	defer db.releaseIndexWithDrain(idx, false)
	if sysRoot == 0 {
		return nil, templ.ErrMissingTemplate
	}
	var set *valuelog.Set
	if db.valueLogManager != nil {
		set = db.valueLogManager.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = db.valueLogManager.Release(set)
			}
		}()
	}
	reader := newValueReader(set)
	tr := tree.New(idx.pager, reader, sysRoot)
	return loadFromTree(tr, reader.Read)
}

// SetDictCallbacks updates the backend's dictionary callbacks and refreshes
// valueLogManager's DictLookup hook. Passing nil for lookup falls back to
// db.LookupSystemDictBytes.
func (db *DB) SetDictCallbacks(
	lookup valuelog.DictLookup,
	currentForClass func(context.Context, string) (uint64, error),
	leafPayloadMode func(context.Context, uint64) (bool, bool, error),
	put func(context.Context, []byte) (uint64, error),
	setCurrentForClass func(context.Context, string, uint64) error,
	setLeafPayloadMode func(context.Context, uint64, bool) error,
	publishRewriteLeaf func(context.Context, []byte, string, bool) (uint64, error),
) {
	if db == nil {
		return
	}
	if lookup == nil {
		if db.valueLogDictLookup != nil {
			lookup = db.valueLogDictLookup
		} else {
			lookup = db.LookupSystemDictBytes
		}
	}
	db.valueLogDictLookup = lookup
	db.valueLogDictCurrentForClass = currentForClass
	db.valueLogDictLeafPayloadMode = leafPayloadMode
	db.valueLogDictPut = put
	db.valueLogDictSetCurrentForClass = setCurrentForClass
	db.valueLogDictSetLeafPayloadMode = setLeafPayloadMode
	db.valueLogDictPublishRewriteLeaf = publishRewriteLeaf
	if db.valueLogManager != nil {
		db.valueLogManager.SetDictLookup(lookup)
	}
}

// SetValueLogDictSampleCollector registers an optional callback that receives
// early bootstrap document samples from native COW writers before the first
// physical value-log flush.
func (db *DB) SetValueLogDictSampleCollector(fn func([][]byte)) {
	if db == nil {
		return
	}
	if fn == nil {
		db.valueLogDictSampleCollector.Store(nil)
		return
	}
	db.valueLogDictSampleCollector.Store(&fn)
}

// CollectValueLogDictSamples forwards early bootstrap samples to the caching
// layer's dictionary trainer when registered.
func (db *DB) CollectValueLogDictSamples(values [][]byte) {
	if db == nil || len(values) == 0 {
		return
	}
	if fn := db.valueLogDictSampleCollector.Load(); fn != nil && *fn != nil {
		(*fn)(values)
	}
}

// AppendRawSystemValueLog appends an uncompressed, non-dictionary-encoded
// (dictID=0, templateID=0) payload to maindb's dedicated system value-log lane,
// protects the returned ValuePtr from concurrent ValueLogGC until a subsequent
// ApplySystemOps (or ReleaseValueLogValues on abandonment), and returns it for
// atomic inclusion in SystemRootPageID.
func (db *DB) AppendRawSystemValueLog(rid uint64, val []byte) (page.ValuePtr, error) {
	if db == nil {
		return page.ValuePtr{}, ErrClosed
	}
	if db.closing.Load() {
		return page.ValuePtr{}, ErrClosed
	}
	if db.readOnly {
		return page.ValuePtr{}, ErrReadOnly
	}
	db.publishPrepareMu.RLock()
	defer db.publishPrepareMu.RUnlock()
	db.systemVLogMu.Lock()
	defer db.systemVLogMu.Unlock()
	if db.closing.Load() {
		return page.ValuePtr{}, ErrClosed
	}

	writer, err := db.ensureSystemValueLogWriterLocked()
	if err != nil {
		return page.ValuePtr{}, err
	}
	if rid == 0 {
		db.systemVLogNextRID++
		rid = db.systemVLogNextRID
	}
	ptr, err := writer.Append(0, nil, rid, val)
	if err != nil {
		return page.ValuePtr{}, err
	}
	if err := writer.Flush(); err != nil {
		return page.ValuePtr{}, err
	}
	db.protectPendingValueLogAppendPtrs([]page.ValuePtr{ptr})
	return ptr, nil
}

func (db *DB) ensureSystemValueLogWriterLocked() (*valuelog.Writer, error) {
	if db.systemVLogWriter != nil {
		stillRegistered := true
		if db.valueLogManager != nil && db.systemVLogFileID != 0 {
			set := db.valueLogManager.CurrentSetNoRefresh()
			if set != nil {
				_, stillRegistered = set.Files[db.systemVLogFileID]
				_ = db.valueLogManager.Release(set)
			} else {
				stillRegistered = false
			}
		}
		if stillRegistered {
			return db.systemVLogWriter, nil
		}
		_ = db.systemVLogWriter.Close()
		db.systemVLogWriter = nil
		db.systemVLogFileID = 0
	}
	if db.dir == "" {
		return nil, fmt.Errorf("treedb: missing backend dir for system value log")
	}
	valueLogDir := ValueLogDirPath(db.dir)
	if err := os.MkdirAll(valueLogDir, 0o700); err != nil {
		return nil, err
	}
	seq, err := nextSystemValueLogSeq(valueLogDir, SystemValueLogLaneID)
	if err != nil {
		return nil, err
	}
	if seq <= db.systemVLogSeq {
		seq = db.systemVLogSeq + 1
	}
	fileID, err := valuelog.EncodeFileID(SystemValueLogLaneID, seq)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(valueLogDir, fmt.Sprintf("value-l%d-%06d.log", SystemValueLogLaneID, seq))
	writer, err := valuelog.NewWriterWithStableResourcePinRegistry(path, fileID, db.StableResourceIdentityPinRegistry())
	if err != nil {
		return nil, err
	}
	writer.SetCipher(db.frameCipher)
	if err := db.RegisterValueLogSegment(path, fileID); err != nil {
		return nil, errors.Join(err, writer.Close())
	}
	db.systemVLogWriter = writer
	db.systemVLogFileID = fileID
	db.systemVLogSeq = seq
	return writer, nil
}

func (db *DB) closeSystemValueLogWriter() error {
	if db == nil {
		return nil
	}
	db.systemVLogMu.Lock()
	writer := db.systemVLogWriter
	db.systemVLogWriter = nil
	db.systemVLogFileID = 0
	db.systemVLogMu.Unlock()
	if writer == nil {
		return nil
	}
	return writer.Close()
}

func (db *DB) closeSystemValueLogWriterIfFileID(fileID uint32) error {
	if db == nil || fileID == 0 {
		return nil
	}
	db.systemVLogMu.Lock()
	if db.systemVLogWriter == nil || db.systemVLogFileID != fileID {
		db.systemVLogMu.Unlock()
		return nil
	}
	writer := db.systemVLogWriter
	db.systemVLogWriter = nil
	db.systemVLogFileID = 0
	db.systemVLogMu.Unlock()
	return writer.Close()
}

func (db *DB) syncSystemValueLogWriterIfOpen() error {
	if db == nil {
		return nil
	}
	db.systemVLogMu.Lock()
	defer db.systemVLogMu.Unlock()
	if db.systemVLogWriter == nil {
		return nil
	}
	return db.systemVLogWriter.Sync()
}

func nextSystemValueLogSeq(dir string, lane uint32) (uint32, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return 1, nil
		}
		return 0, err
	}
	prefix := fmt.Sprintf("value-l%d-", lane)
	var maxSeq uint32
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".log") {
			continue
		}
		core := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ".log")
		seqVal, err := strconv.ParseUint(core, 10, 32)
		if err != nil {
			continue
		}
		if uint32(seqVal) > maxSeq {
			maxSeq = uint32(seqVal)
		}
	}
	return maxSeq + 1, nil
}

// SetSystemRootMutationFence registers an optional begin/finish fence (used by
// caching.DB in COW mode) that fences cached writers and refreshes the COW
// backend basis around SystemRootPageID-only metadata commits such as
// dictionary publication.
func (db *DB) SetSystemRootMutationFence(begin func() (func() error, error)) {
	if db == nil {
		return
	}
	db.systemRootMutationFenceMu.Lock()
	db.systemRootMutationFence = begin
	db.systemRootMutationFenceMu.Unlock()
}

func (db *DB) systemRootMutationFenceFn() func() (func() error, error) {
	if db == nil {
		return nil
	}
	db.systemRootMutationFenceMu.RLock()
	begin := db.systemRootMutationFence
	db.systemRootMutationFenceMu.RUnlock()
	return begin
}

func collectPendingSystemValueLogPtrCounts(ops []SystemKVOp) map[page.ValuePtr]int64 {
	var counts map[page.ValuePtr]int64
	for _, op := range ops {
		if op.Delete || !op.IsPointer || op.ValuePtr.FileID == 0 || !page.IsValueLogFileID(op.ValuePtr.FileID) {
			continue
		}
		if counts == nil {
			counts = make(map[page.ValuePtr]int64, 1)
		}
		counts[op.ValuePtr]++
	}
	return counts
}

// ReleasePendingSystemKVOps releases GC protection pins for any raw system
// value-log pointers accumulated in ops when a caller aborts before invoking
// ApplySystemOps or StageSystemOps.
func (db *DB) ReleasePendingSystemKVOps(ops []SystemKVOp) {
	if db == nil || len(ops) == 0 {
		return
	}
	if pendingPtrs := collectPendingSystemValueLogPtrCounts(ops); len(pendingPtrs) > 0 {
		db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
	}
}

// ApplySystemOps atomically applies a batch of inline, pointer, or tombstone
// mutations to SystemRootPageID while preserving UserRootPageID and
// AppliedCommandLSN. System-tree leaf placement follows the DB's uniform
// systemRootOrderedPublishOptions policy so internal nodes never mix pager and
// leaf-log child references.
func (db *DB) ApplySystemOps(ops []SystemKVOp, sync bool) error {
	if db == nil {
		return ErrClosed
	}
	pendingPtrs := collectPendingSystemValueLogPtrCounts(ops)
	if len(pendingPtrs) > 0 {
		defer db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
	}
	if db.closing.Load() {
		return ErrClosed
	}
	if db.readOnly {
		return ErrReadOnly
	}
	if len(ops) == 0 {
		return nil
	}
	var finish func() error
	if begin := db.systemRootMutationFenceFn(); begin != nil {
		var fenceErr error
		finish, fenceErr = begin()
		if fenceErr != nil {
			return fenceErr
		}
	}
	err := db.applySystemOpsDirect(ops, sync)
	if finish != nil {
		return errors.Join(err, finish())
	}
	return err
}

func (db *DB) applySystemOpsDirect(ops []SystemKVOp, sync bool) error {
	_, _, _, err := db.applySystemOpsDirectWithCommitSeq(ops, sync)
	return err
}

func (db *DB) applySystemOpsDirectWithCommitSeq(ops []SystemKVOp, sync bool) (commitSeq uint64, accepted bool, physicallyDurable bool, retErr error) {
	return db.applySystemOpsDirectWithCommitSeqContext(context.Background(), ops, sync)
}

func (db *DB) applySystemOpsDirectWithCommitSeqContext(ctx context.Context, ops []SystemKVOp, sync bool) (commitSeq uint64, accepted bool, physicallyDurable bool, retErr error) {
	commitSeq, accepted, physicallyDurable, _, _, retErr = db.applySystemOpsDirectWithCommitSeqGuardOptionsContext(ctx, ops, sync, false, 0, 0, nil, nil, false, false)
	return commitSeq, accepted, physicallyDurable, retErr
}

// applySystemOpsDirectIfCommitSeq applies ops to SystemRootPageID only if
// db.meta.CommitSeq still equals wantSeq and db.meta.SystemRootPageID still
// equals wantSystemRoot (and preCommitCheck, when non-nil, returns true) while
// db.writeMu is held. If the guard fails, it returns stale=true with zero
// mutations. onAccepted (when non-nil) runs immediately after the new
// SystemRootPageID is installed in memory and before waiting for physical
// publication so callers can evict caches and release systemMetaPublishMu
// before any durability callbacks execute. Post-commit work is returned as
// postWork so callers can run it after releasing outer maintenance fences.
func (db *DB) applySystemOpsDirectIfCommitSeq(ops []SystemKVOp, wantSeq, wantSystemRoot uint64, sync bool, preCommitCheck func() bool, onAccepted func()) (stale bool, postWork func(), err error) {
	_, _, _, stale, postWork, err = db.applySystemOpsDirectWithCommitSeqGuardOptions(ops, sync, true, wantSeq, wantSystemRoot, preCommitCheck, onAccepted, true, true)
	return stale, postWork, err
}

func (db *DB) applySystemOpsDirectWithCommitSeqGuard(ops []SystemKVOp, sync bool, checkGuard bool, wantSeq, wantSystemRoot uint64, preCommitCheck func() bool, onAccepted func(), deferPostWork bool) (commitSeq uint64, accepted bool, physicallyDurable bool, stale bool, postWork func(), retErr error) {
	return db.applySystemOpsDirectWithCommitSeqGuardOptions(ops, sync, checkGuard, wantSeq, wantSystemRoot, preCommitCheck, onAccepted, deferPostWork, false)
}

func (db *DB) applySystemOpsDirectWithCommitSeqGuardOptions(ops []SystemKVOp, sync bool, checkGuard bool, wantSeq, wantSystemRoot uint64, preCommitCheck func() bool, onAccepted func(), deferPostWork bool, maintenanceCommit bool) (commitSeq uint64, accepted bool, physicallyDurable bool, stale bool, postWork func(), retErr error) {
	return db.applySystemOpsDirectWithCommitSeqGuardOptionsContext(context.Background(), ops, sync, checkGuard, wantSeq, wantSystemRoot, preCommitCheck, onAccepted, deferPostWork, maintenanceCommit)
}

func (db *DB) applySystemOpsDirectWithCommitSeqGuardOptionsContext(ctx context.Context, ops []SystemKVOp, sync bool, checkGuard bool, wantSeq, wantSystemRoot uint64, preCommitCheck func() bool, onAccepted func(), deferPostWork bool, maintenanceCommit bool) (commitSeq uint64, accepted bool, physicallyDurable bool, stale bool, postWork func(), retErr error) {
	if db == nil {
		return 0, false, false, false, nil, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, false, false, false, nil, err
	}
	if db.closing.Load() {
		return 0, false, false, false, nil, ErrClosed
	}
	if db.readOnly {
		return 0, false, false, false, nil, ErrReadOnly
	}
	if len(ops) == 0 {
		return 0, false, false, false, nil, nil
	}
	sortedOps, hasPointer, hasDelete := normalizeSystemKVOps(ops)
	db.recordRecentSystemMetadataIDs(sortedOps)
	if len(sortedOps) == 0 {
		return 0, false, false, false, nil, nil
	}
	if sync && hasPointer {
		if err := db.syncSystemValueLogWriterIfOpen(); err != nil {
			return 0, false, false, false, nil, err
		}
	}
	touchesMetaRefs := systemOpsTouchMetadataRefs(sortedOps)
	if hasPointer && touchesMetaRefs {
		if err := db.RefreshValueLogSet(); err != nil {
			return 0, false, false, false, nil, err
		}
	}

	const maxConcurrentRetries = 8
	for attempt := 0; attempt <= maxConcurrentRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, false, false, false, nil, err
		}
		publishLocked := false
		unlockPublish := func() {
			if publishLocked {
				db.systemMetaPublishMu.Unlock()
				publishLocked = false
			}
		}
		// Serialize direct metadata-affecting system-root mutations against
		// StageSystemOps from reference validation through in-memory
		// SystemRootPageID activation. SystemMetadataGC (maintenanceCommit=true)
		// already holds this lock and unlocks it inside onAccepted.
		// Lock order: systemMetaPublishMu -> writeMu -> stagedSystemOpsMu -> db.mu.
		if !maintenanceCommit {
			if err := db.publishPrepareMu.WaitWhileWriterWaitingContext(ctx); err != nil {
				return 0, false, false, false, nil, err
			}
		}
		if touchesMetaRefs && !maintenanceCommit {
			if err := lockRWMutexContext(ctx, &db.systemMetaPublishMu); err != nil {
				return 0, false, false, false, nil, err
			}
			publishLocked = true
		}
		if err := db.acquireWriteAdmissionContext(ctx); err != nil {
			unlockPublish()
			return 0, false, false, false, nil, err
		}
		writeLocked := true
		unlockWrite := func() {
			if writeLocked {
				db.writeMu.Unlock()
				writeLocked = false
			}
		}
		if db.readOnly {
			unlockWrite()
			unlockPublish()
			return 0, false, false, false, nil, ErrReadOnly
		}

		db.mu.RLock()
		userRoot := db.meta.UserRootPageID
		baseSystemRoot := db.meta.SystemRootPageID
		baseSeq := db.meta.CommitSeq
		db.mu.RUnlock()

		if checkGuard && (baseSeq != wantSeq || baseSystemRoot != wantSystemRoot) {
			unlockWrite()
			unlockPublish()
			return 0, false, false, true, nil, nil
		}
		if preCommitCheck != nil && !preCommitCheck() {
			unlockWrite()
			unlockPublish()
			return 0, false, false, true, nil, nil
		}
		if touchesMetaRefs {
			if err := db.validateDirectSystemOpReferencesLocked(baseSystemRoot, sortedOps); err != nil {
				unlockWrite()
				unlockPublish()
				return 0, false, false, false, nil, err
			}
			// Always check staged/in-flight ops under stagedSystemOpsMu (no lock-free
			// counter skip) so direct deletions or chunk mutations cannot invalidate
			// already-accepted references. systemMetaPublishMu stays held through
			// in-memory SystemRootPageID activation below.
			db.stagedSystemOpsMu.Lock()
			if len(db.stagedSystemOps) > 0 || len(db.stagedSystemOpsInFlight) > 0 {
				var combined []SystemKVOp
				for _, op := range sortedOps {
					if systemOpTouchesMetadataRefs(op) {
						combined = append(combined, op)
					}
				}
				directCount := len(combined)
				for _, inFlight := range db.stagedSystemOpsInFlight {
					for _, batch := range inFlight.batches {
						for _, op := range batch.ops {
							if systemOpTouchesMetadataRefs(op) {
								combined = append(combined, op)
							}
						}
					}
				}
				for _, batch := range db.stagedSystemOps {
					for _, op := range batch.ops {
						if systemOpTouchesMetadataRefs(op) {
							combined = append(combined, op)
						}
					}
				}
				if len(combined) > directCount {
					combinedSorted, _, _ := normalizeSystemKVOps(combined)
					err := db.validateDirectSystemOpReferencesLocked(baseSystemRoot, combinedSorted)
					db.stagedSystemOpsMu.Unlock()
					if err != nil {
						unlockWrite()
						unlockPublish()
						return 0, false, false, false, nil, err
					}
				} else {
					db.stagedSystemOpsMu.Unlock()
				}
			} else {
				db.stagedSystemOpsMu.Unlock()
			}
		}

		systemOpts := systemRootOrderedPublishOptions(db)

		trackValueLogRefs := (hasPointer || hasDelete) && db.valueLogRefTracker != nil
		iter := newSystemKVOpIterator(sortedOps)
		newSystemRoot, retired, metrics, touchedValueLogSegments, vlogRefDelta, err := db.publishOrderedRootDeltaIteratorWithValueLogRefs(
			baseSystemRoot, iter, systemOpts, baseSeq, trackValueLogRefs, false,
		)
		if err != nil {
			unlockWrite()
			unlockPublish()
			return 0, false, false, false, nil, err
		}

		db.mu.RLock()
		curUserRoot := db.meta.UserRootPageID
		curSystemRoot := db.meta.SystemRootPageID
		db.mu.RUnlock()
		if curUserRoot != userRoot || curSystemRoot != baseSystemRoot {
			if vlogRefDelta != nil {
				releaseValueLogRefDelta(vlogRefDelta)
			}
			unlockWrite()
			unlockPublish()
			if checkGuard {
				return 0, false, false, true, nil, nil
			}
			if attempt < maxConcurrentRetries {
				continue
			}
			return 0, false, false, false, nil, errors.New("treedb: concurrent modification detected during system KV publish")
		}

		var finalizeOpts finalizeCommitOptions
		finalizeOpts.maintenanceCommit = maintenanceCommit
		finalizeOpts.negativeCoverage = db.prepareNegativeCoverage(db.idx.Load(), baseSeq, userRoot, userRoot, nil)
		if db.privateCOWOwner != nil {
			finalizeOpts.privateCOWRewrite = newPrivateCOWRewriteFinalization(db.privateCOWOwner, nil)
		}
		finalizeOpts.onAccepted = func() {
			if onAccepted != nil {
				onAccepted()
			}
			unlockPublish()
		}
		if err := ctx.Err(); err != nil {
			if vlogRefDelta != nil {
				releaseValueLogRefDelta(vlogRefDelta)
			}
			unlockWrite()
			unlockPublish()
			return 0, false, false, false, nil, err
		}
		forceRefresh := hasPointer || len(touchedValueLogSegments) > 0
		post, err := db.finalizeCommitReleasingRootSerialization(
			userRoot, newSystemRoot, retired, sync, metrics, touchedValueLogSegments,
			forceRefresh, vlogRefDelta, nil, nil, finalizeOpts,
			baseSeq,
			unlockWrite,
			nil,
		)
		unlockWrite()
		unlockPublish()
		if err != nil {
			if vlogRefDelta != nil && !post.accepted {
				releaseValueLogRefDelta(vlogRefDelta)
			}
			if !post.accepted && !checkGuard && errors.Is(err, errDurableRootCandidateStale) && attempt < maxConcurrentRetries {
				continue
			}
			return post.commitSeq, post.accepted, post.physicallyDurable, false, nil, err
		}
		if deferPostWork {
			postCopy := post
			postWork = func() {
				db.finalizeCommitPostWork(postCopy)
			}
		} else {
			db.finalizeCommitPostWork(post)
		}
		if hasPointer {
			if err := db.RefreshValueLogSet(); err != nil {
				return post.commitSeq, post.accepted, post.physicallyDurable, false, postWork, err
			}
		}
		for _, op := range sortedOps {
			if !op.Delete && bytes.HasPrefix(op.Key, systemTemplateDefPrefix) {
				db.EnsureSystemTemplateLookup()
				break
			}
		}
		return post.commitSeq, post.accepted, post.physicallyDurable, false, postWork, nil
	}
	return 0, false, false, false, nil, errors.New("treedb: concurrent modification detected during system KV publish")
}

type stagedSystemOpBatch struct {
	ops         []SystemKVOp
	pendingPtrs map[page.ValuePtr]int64
	onDurable   func()
}

type inFlightStagedSystemOps struct {
	token    uint64
	batches  []stagedSystemOpBatch
	barriers []func()
}

type stagedSystemSyncWaiter struct {
	commitSeq uint64
	onDurable func()
}

type piggybackedSystemOps struct {
	batches                 []stagedSystemOpBatch
	inFlightToken           uint64
	newSystemRoot           uint64
	retired                 []uint64
	metrics                 adaptive.Metrics
	touchedValueLogSegments []uint32
	vlogRefDelta            *valueLogRefDelta
	hasPointer              bool
	hasTemplateDef          bool
	inFlightUnsynced        bool
}

func cloneSystemKVOps(ops []SystemKVOp) []SystemKVOp {
	out := make([]SystemKVOp, len(ops))
	for i, op := range ops {
		cp := op
		if op.Key != nil {
			cp.Key = append([]byte(nil), op.Key...)
		}
		if op.Value != nil {
			cp.Value = append([]byte(nil), op.Value...)
		}
		out[i] = cp
	}
	return out
}

func (db *DB) requiresSyncForSystemDictActivation() bool {
	if db == nil {
		return true
	}
	return db.durability != DurabilityWALOffRelaxed
}

func (db *DB) updateStagedSystemOpsCountLocked() {
	db.stagedSystemOpsCount.Store(int32(len(db.stagedSystemOps)))
}

// StageSystemOps queues SystemRootPageID mutations in memory so the next
// user-root flush, batch write, or checkpoint piggybacks them atomically into
// its single commit without an extra fsync or COW write fence. Any raw system
// value-log pointers remain GC-pinned until the piggybacked commit accepts or
// the DB closes. onDurable runs only after the committed SystemRootPageID is
// safe for foreground writers to reference (synced when WAL/CommandWAL is
// enabled; immediately upon commit in WALOffRelaxed mode).
func (db *DB) StageSystemOps(ops []SystemKVOp, onDurable func()) error {
	if db == nil {
		return ErrClosed
	}
	pendingPtrs := collectPendingSystemValueLogPtrCounts(ops)
	if db.closing.Load() {
		if len(pendingPtrs) > 0 {
			db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
		}
		return ErrClosed
	}
	if db.readOnly {
		if len(pendingPtrs) > 0 {
			db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
		}
		return ErrReadOnly
	}
	if len(ops) == 0 {
		if onDurable == nil {
			return nil
		}
		db.stagedSystemOpsMu.Lock()
		if len(db.stagedSystemOps) > 0 {
			db.stagedSystemOps = append(db.stagedSystemOps, stagedSystemOpBatch{
				onDurable: onDurable,
			})
			db.updateStagedSystemOpsCountLocked()
			db.stagedSystemOpsMu.Unlock()
			return nil
		}
		if len(db.stagedSystemOpsInFlight) > 0 {
			// Attach the callback-only barrier directly to the newest in-flight
			// drained publication so a concurrent FlushStagedSystemOps cannot
			// drain and fire it before the in-flight batch commits and syncs.
			last := &db.stagedSystemOpsInFlight[len(db.stagedSystemOpsInFlight)-1]
			last.barriers = append(last.barriers, onDurable)
			db.stagedSystemOpsMu.Unlock()
			return nil
		}
		if db.requiresSyncForSystemDictActivation() && len(db.stagedSystemSyncWaiters) > 0 {
			var maxWaiterSeq uint64
			for _, w := range db.stagedSystemSyncWaiters {
				if w.commitSeq > maxWaiterSeq {
					maxWaiterSeq = w.commitSeq
				}
			}
			db.stagedSystemSyncWaiters = append(db.stagedSystemSyncWaiters, stagedSystemSyncWaiter{
				commitSeq: maxWaiterSeq,
				onDurable: onDurable,
			})
			db.stagedSystemSyncWaitersCount.Store(int32(len(db.stagedSystemSyncWaiters)))
			db.stagedSystemOpsMu.Unlock()
			return nil
		}
		db.stagedSystemOpsMu.Unlock()
		onDurable()
		return nil
	}
	cloned := cloneSystemKVOps(ops)
	if !systemOpsTouchMetadataRefs(cloned) {
		db.stagedSystemOpsMu.Lock()
		if db.closing.Load() {
			db.stagedSystemOpsMu.Unlock()
			if len(pendingPtrs) > 0 {
				db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
			}
			return ErrClosed
		}
		db.stagedSystemOps = append(db.stagedSystemOps, stagedSystemOpBatch{
			ops:         cloned,
			pendingPtrs: pendingPtrs,
			onDurable:   onDurable,
		})
		db.updateStagedSystemOpsCountLocked()
		db.stagedSystemOpsMu.Unlock()
		db.recordRecentSystemMetadataIDs(cloned)
		return nil
	}
	if len(pendingPtrs) > 0 {
		// Refresh before acquiring publish/staging locks so newly appended
		// pointer-backed dict definitions (e.g. from StagePublishDict) are
		// visible to checksum validation without calling RefreshValueLogSet
		// under stagedSystemOpsMu.
		if err := db.RefreshValueLogSet(); err != nil {
			db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
			return err
		}
	}
	// Serialize staging against destructive SystemMetadataGC / direct deletes
	// and hold stagedSystemOpsMu across validation + enqueue so concurrent
	// StageSystemOps cannot interleave a delete with a reference and wedge
	// subsequent writes.
	db.systemMetaPublishMu.RLock()
	defer db.systemMetaPublishMu.RUnlock()
	db.stagedSystemOpsMu.Lock()
	if db.closing.Load() {
		db.stagedSystemOpsMu.Unlock()
		if len(pendingPtrs) > 0 {
			db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
		}
		return ErrClosed
	}
	if err := db.validateStagedSystemOpReferencesLocked(cloned); err != nil {
		db.stagedSystemOpsMu.Unlock()
		if len(pendingPtrs) > 0 {
			db.releasePendingValueLogAppendPtrCounts(pendingPtrs)
		}
		return err
	}
	db.stagedSystemOps = append(db.stagedSystemOps, stagedSystemOpBatch{
		ops:         cloned,
		pendingPtrs: pendingPtrs,
		onDurable:   onDurable,
	})
	db.updateStagedSystemOpsCountLocked()
	db.stagedSystemOpsMu.Unlock()
	db.recordRecentSystemMetadataIDs(cloned)
	return nil
}

func systemOpTouchesMetadataRefs(op SystemKVOp) bool {
	k := op.Key
	return bytes.HasPrefix(k, systemDictBytesPrefix) ||
		bytes.HasPrefix(k, systemDictChunkPrefix) ||
		bytes.HasPrefix(k, systemDictHashPrefix) ||
		bytes.Equal(k, systemDictCurrentKey) ||
		bytes.HasPrefix(k, systemDictCurrentPrefix) ||
		bytes.HasPrefix(k, systemTemplateDefPrefix) ||
		bytes.HasPrefix(k, systemTemplateFPPrefix)
}

func systemOpsTouchMetadataRefs(ops []SystemKVOp) bool {
	for i := range ops {
		if systemOpTouchesMetadataRefs(ops[i]) {
			return true
		}
	}
	return false
}

// validateDirectSystemOpReferencesLocked verifies inside db.writeMu against
// baseSystemRoot that any dict/current*, dict/hash/*, or template/fp/*
// activation in ops references a valid definition (including required chunks
// for chunked dictionaries and pointer payload checksums) either written in ops
// and not deleted or present in baseSystemRoot.
func (db *DB) validateDirectSystemOpReferencesLocked(baseSystemRoot uint64, ops []SystemKVOp) error {
	if !systemOpsTouchMetadataRefs(ops) {
		return nil
	}
	var set *valuelog.Set
	var reader valueReader
	if db.valueLogManager != nil {
		set = db.valueLogManager.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = db.valueLogManager.Release(set)
			}
		}()
		reader = newValueReader(set)
	}
	var tr *tree.Tree
	if baseSystemRoot != 0 {
		idx := db.idx.Load()
		if idx == nil || idx.pager == nil {
			return ErrClosed
		}
		tr = tree.New(idx.pager, &reader, baseSystemRoot)
	}
	var readPtr func(page.ValuePtr) ([]byte, error)
	if set != nil {
		readPtr = reader.Read
	}
	return validateSystemOpSetWithTree(tr, readPtr, ops)
}

// validateSystemOpSetWithTree validates a normalized (last-write-wins) system
// op set against base tree tr: every dict/current*, dict/hash/*, and
// template/fp/* reference (including surviving committed dict/current* markers
// when dict definitions or chunks are mutated) must resolve to a live, valid
// definition (inline, pointer, or chunked).
func validateSystemOpSetWithTree(tr *tree.Tree, readPtr func(page.ValuePtr) ([]byte, error), ops []SystemKVOp) error {
	var dictDefs map[uint64]SystemKVOp
	var dictChunks map[uint64]map[uint32]SystemKVOp
	var tplDefs map[uint64]bool
	var refDicts, refTpls []uint64
	var overriddenCurrent map[string]struct{}
	for _, op := range ops {
		switch {
		case bytes.HasPrefix(op.Key, systemDictBytesPrefix):
			if id, ok := parseSystemDictBytesKey(op.Key); ok {
				if dictDefs == nil {
					dictDefs = make(map[uint64]SystemKVOp, 2)
				}
				dictDefs[id] = op
			}
		case bytes.HasPrefix(op.Key, systemDictChunkPrefix):
			if id, chunkIdx, ok := parseSystemDictChunkKey(op.Key); ok {
				if dictChunks == nil {
					dictChunks = make(map[uint64]map[uint32]SystemKVOp, 2)
				}
				perDict := dictChunks[id]
				if perDict == nil {
					perDict = make(map[uint32]SystemKVOp, 4)
					dictChunks[id] = perDict
				}
				perDict[chunkIdx] = op
			}
		case bytes.Equal(op.Key, systemDictCurrentKey) || bytes.HasPrefix(op.Key, systemDictCurrentPrefix):
			if overriddenCurrent == nil {
				overriddenCurrent = make(map[string]struct{}, 2)
			}
			overriddenCurrent[string(op.Key)] = struct{}{}
			if !op.Delete {
				if op.IsPointer {
					return fmt.Errorf("treedb: dict current key %q must be inline", op.Key)
				}
				if len(op.Value) == 8 {
					if id := binary.BigEndian.Uint64(op.Value); id != 0 {
						refDicts = append(refDicts, id)
					}
				}
			}
		case !op.Delete && bytes.HasPrefix(op.Key, systemDictHashPrefix):
			if op.IsPointer {
				return fmt.Errorf("treedb: dict hash key %q must be inline", op.Key)
			}
			if len(op.Value) == 8 {
				if id := binary.BigEndian.Uint64(op.Value); id != 0 {
					refDicts = append(refDicts, id)
				}
			}
		case bytes.HasPrefix(op.Key, systemTemplateDefPrefix):
			if id, ok := parseSystemTemplateDefKey(op.Key); ok {
				if tplDefs == nil {
					tplDefs = make(map[uint64]bool, 2)
				}
				tplDefs[id] = !op.Delete
			}
		case !op.Delete && bytes.HasPrefix(op.Key, systemTemplateFPPrefix):
			if !op.IsPointer && len(op.Value) > 0 {
				cands, err := decodeSystemTemplateFPCandidates(op.Value)
				if err != nil {
					return err
				}
				for _, c := range cands {
					if c.id != 0 {
						refTpls = append(refTpls, c.id)
					}
				}
			}
		}
	}
	// Protect surviving committed dict/current* markers when a batch deletes or
	// replaces a dict definition or mutates its chunks without rotating current.
	if tr != nil && (len(dictDefs) > 0 || len(dictChunks) > 0) {
		addCommittedCurrent := func(key, val []byte) {
			if _, replaced := overriddenCurrent[string(key)]; replaced {
				return
			}
			if len(val) != 8 {
				return
			}
			id := binary.BigEndian.Uint64(val)
			if id == 0 {
				return
			}
			_, defMutated := dictDefs[id]
			_, chunkMutated := dictChunks[id]
			if defMutated || chunkMutated {
				refDicts = append(refDicts, id)
			}
		}
		if entry, err := tr.GetEntry(systemDictCurrentKey); err == nil && entry.Flags&(node.FlagTombstone|node.FlagPointer) == 0 {
			addCommittedCurrent(systemDictCurrentKey, entry.Value)
		} else if err != nil && !errors.Is(err, tree.ErrKeyNotFound) {
			return err
		}
		it := tr.Iterator(systemDictCurrentPrefix, []byte("dict/current0"))
		for it.Valid() {
			addCommittedCurrent(it.Key(), it.Value())
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return err
		}
		_ = it.Close()
	}
	if len(refDicts) == 0 && len(refTpls) == 0 {
		return nil
	}
	entryExists := func(key []byte) (bool, error) {
		if tr == nil {
			return false, nil
		}
		entry, err := tr.GetEntry(key)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return false, nil
			}
			return false, err
		}
		return entry.Flags&node.FlagTombstone == 0, nil
	}
	validatePointerDict := func(id uint64, ptr page.ValuePtr) error {
		if readPtr == nil {
			return fmt.Errorf("treedb: dict %d requires value log reader", id)
		}
		val, err := readPtr(ptr)
		if err != nil {
			return fmt.Errorf("treedb: dict %d pointer read failed: %w", id, err)
		}
		sum := sha256.Sum256(val)
		if binary.BigEndian.Uint64(sum[:8]) != id {
			return fmt.Errorf("treedb: dict %d pointer sha256 mismatch", id)
		}
		return nil
	}
	validateInlineDictEntry := func(id uint64, encoded []byte) error {
		if len(encoded) == 0 {
			return fmt.Errorf("treedb: cannot activate empty inline dict %d", id)
		}
		switch encoded[0] {
		case SystemDictEncodingInline:
			sum := sha256.Sum256(encoded[1:])
			if binary.BigEndian.Uint64(sum[:8]) != id {
				return fmt.Errorf("treedb: dict %d inline sha256 mismatch", id)
			}
			return nil
		case SystemDictEncodingChunked:
			return nil
		default:
			return fmt.Errorf("treedb: dict %d unsupported encoding tag %#x", id, encoded[0])
		}
	}
	validateChunkedDict := func(id uint64, header []byte) error {
		chunkCount, totalLen, wantSum, err := DecodeSystemDictChunkHeader(header)
		if err != nil {
			return fmt.Errorf("treedb: invalid chunk header for dict %d: %w", id, err)
		}
		if totalLen > MaxSystemDictBytes {
			return fmt.Errorf("treedb: dict %d chunk length %d exceeds max %d", id, totalLen, MaxSystemDictBytes)
		}
		if binary.BigEndian.Uint64(wantSum[:8]) != id {
			return fmt.Errorf("treedb: dict %d chunk header sha256 prefix mismatch", id)
		}
		pending := dictChunks[id]
		h := sha256.New()
		var gotLen uint64
		for i := uint32(0); i < chunkCount; i++ {
			var chunkVal []byte
			if op, ok := pending[i]; ok {
				if op.Delete {
					return fmt.Errorf("treedb: cannot activate dict %d with deleted chunk %d/%d: %w", id, i, chunkCount, valuelog.ErrMissingDict)
				}
				if op.IsPointer {
					return fmt.Errorf("treedb: dict %d chunk %d invalid pointer flag", id, i)
				}
				chunkVal = op.Value
			} else {
				if tr == nil {
					return fmt.Errorf("treedb: cannot activate dict %d missing chunk %d/%d: %w", id, i, chunkCount, valuelog.ErrMissingDict)
				}
				chunkEntry, err := tr.GetEntry(SystemDictChunkKey(id, i))
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						return fmt.Errorf("treedb: cannot activate dict %d missing chunk %d/%d: %w", id, i, chunkCount, valuelog.ErrMissingDict)
					}
					return err
				}
				if chunkEntry.Flags&node.FlagTombstone != 0 {
					return fmt.Errorf("treedb: cannot activate dict %d missing chunk %d/%d: %w", id, i, chunkCount, valuelog.ErrMissingDict)
				}
				if chunkEntry.Flags&node.FlagPointer != 0 {
					return fmt.Errorf("treedb: dict %d chunk %d invalid pointer flag", id, i)
				}
				chunkVal = chunkEntry.Value
			}
			if gotLen+uint64(len(chunkVal)) > uint64(totalLen) {
				return fmt.Errorf("treedb: dict %d chunk length mismatch: got>%d want=%d", id, totalLen, totalLen)
			}
			gotLen += uint64(len(chunkVal))
			_, _ = h.Write(chunkVal)
		}
		if gotLen != uint64(totalLen) {
			return fmt.Errorf("treedb: dict %d chunk length mismatch: got=%d want=%d", id, gotLen, totalLen)
		}
		var gotSum [sha256.Size]byte
		h.Sum(gotSum[:0])
		if gotSum != wantSum {
			return fmt.Errorf("treedb: dict %d chunk sha256 mismatch", id)
		}
		return nil
	}
	for _, id := range refDicts {
		if defOp, ok := dictDefs[id]; ok {
			if defOp.Delete {
				return fmt.Errorf("treedb: cannot activate deleted dict %d: %w", id, valuelog.ErrMissingDict)
			}
			if defOp.IsPointer {
				if err := validatePointerDict(id, defOp.ValuePtr); err != nil {
					return err
				}
			} else {
				if err := validateInlineDictEntry(id, defOp.Value); err != nil {
					return err
				}
				if defOp.Value[0] == SystemDictEncodingChunked {
					if err := validateChunkedDict(id, defOp.Value); err != nil {
						return err
					}
				}
			}
			continue
		}
		if tr == nil {
			return fmt.Errorf("treedb: cannot activate missing dict %d: %w", id, valuelog.ErrMissingDict)
		}
		entry, err := tr.GetEntry(SystemDictBytesKey(id))
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return fmt.Errorf("treedb: cannot activate missing dict %d: %w", id, valuelog.ErrMissingDict)
			}
			return err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return fmt.Errorf("treedb: cannot activate missing dict %d: %w", id, valuelog.ErrMissingDict)
		}
		if entry.Flags&node.FlagPointer != 0 {
			if err := validatePointerDict(id, entry.ValuePtr); err != nil {
				return err
			}
		} else {
			if err := validateInlineDictEntry(id, entry.Value); err != nil {
				return err
			}
			if entry.Value[0] == SystemDictEncodingChunked {
				if err := validateChunkedDict(id, entry.Value); err != nil {
					return err
				}
			}
		}
	}
	for _, id := range refTpls {
		if defined, ok := tplDefs[id]; ok {
			if defined {
				continue
			}
			return fmt.Errorf("treedb: cannot index deleted template %d: %w", id, templ.ErrMissingTemplate)
		}
		ok, err := entryExists(SystemTemplateDefKey(id))
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("treedb: cannot index missing template %d: %w", id, templ.ErrMissingTemplate)
		}
	}
	return nil
}

func systemOpsRequireStagedRefValidation(ops []SystemKVOp) bool {
	for i := range ops {
		op := ops[i]
		if !systemOpTouchesMetadataRefs(op) {
			continue
		}
		// Purely additive template definition inserts can only satisfy
		// template/fp/* references; they never invalidate any existing or
		// staged reference.
		if !op.Delete && bytes.HasPrefix(op.Key, systemTemplateDefPrefix) {
			continue
		}
		return true
	}
	return false
}

// validateStagedSystemOpReferencesLocked verifies that the effective combined
// last-write-wins op set across (in-flight + queued + ops) leaves every
// surviving dict/current*, dict/hash/*, and template/fp/* reference pointing
// to a valid live definition (including required chunks for chunked dicts).
// Callers must hold db.systemMetaPublishMu.RLock() and db.stagedSystemOpsMu.Lock().
func (db *DB) validateStagedSystemOpReferencesLocked(ops []SystemKVOp) error {
	if !systemOpsRequireStagedRefValidation(ops) {
		return nil
	}
	var allOps []SystemKVOp
	for _, inFlight := range db.stagedSystemOpsInFlight {
		for _, batch := range inFlight.batches {
			for _, op := range batch.ops {
				if systemOpTouchesMetadataRefs(op) {
					allOps = append(allOps, op)
				}
			}
		}
	}
	for _, batch := range db.stagedSystemOps {
		for _, op := range batch.ops {
			if systemOpTouchesMetadataRefs(op) {
				allOps = append(allOps, op)
			}
		}
	}
	for _, op := range ops {
		if systemOpTouchesMetadataRefs(op) {
			allOps = append(allOps, op)
		}
	}
	sortedOps, _, _ := normalizeSystemKVOps(allOps)
	if len(sortedOps) == 0 {
		return nil
	}

	snap := db.AcquireSnapshot()
	if snap != nil {
		defer func() { _ = snap.Close() }()
		var tr *tree.Tree
		if snap.state != nil && snap.state.SystemRootPageID != 0 {
			tr = tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
		}
		return validateSystemOpSetWithTree(tr, snap.reader.Read, sortedOps)
	}
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		return ErrClosed
	}
	db.mu.RLock()
	sysRoot := db.meta.SystemRootPageID
	db.mu.RUnlock()
	var set *valuelog.Set
	var reader valueReader
	if db.valueLogManager != nil {
		set = db.valueLogManager.CurrentSetNoRefresh()
		defer func() {
			if set != nil {
				_ = db.valueLogManager.Release(set)
			}
		}()
		reader = newValueReader(set)
	}
	var tr *tree.Tree
	if sysRoot != 0 {
		tr = tree.New(idx.pager, &reader, sysRoot)
	}
	var readPtr func(page.ValuePtr) ([]byte, error)
	if set != nil {
		readPtr = reader.Read
	}
	return validateSystemOpSetWithTree(tr, readPtr, sortedOps)
}

// GetSystemIncludingStaged returns the newest pending staged value for key (if
// any pending StageSystemOps batch writes or deletes key) and otherwise falls
// back to GetSystem(key). This allows read-modify-write publishers such as
// templatedb.StageTemplateDef to merge multiple staged routing updates before a
// flush commits them.
func (db *DB) GetSystemIncludingStaged(key []byte) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if db.closing.Load() {
		return nil, ErrClosed
	}
	if db.stagedSystemOpsCount.Load() > 0 || db.stagedSystemOpsInFlightCount.Load() > 0 {
		searchBatches := func(batches []stagedSystemOpBatch) (found bool, deleted bool, isPtr bool, val []byte, ptr page.ValuePtr) {
			for bi := len(batches) - 1; bi >= 0; bi-- {
				ops := batches[bi].ops
				for oi := len(ops) - 1; oi >= 0; oi-- {
					op := ops[oi]
					if !bytes.Equal(op.Key, key) {
						continue
					}
					if op.Delete {
						return true, true, false, nil, page.ValuePtr{}
					}
					if !op.IsPointer {
						return true, false, false, append([]byte(nil), op.Value...), page.ValuePtr{}
					}
					return true, false, true, nil, op.ValuePtr
				}
			}
			return false, false, false, nil, page.ValuePtr{}
		}
		db.stagedSystemOpsMu.Lock()
		found, deleted, isPtr, val, ptr := searchBatches(db.stagedSystemOps)
		if !found {
			for fi := len(db.stagedSystemOpsInFlight) - 1; fi >= 0; fi-- {
				found, deleted, isPtr, val, ptr = searchBatches(db.stagedSystemOpsInFlight[fi].batches)
				if found {
					break
				}
			}
		}
		db.stagedSystemOpsMu.Unlock()
		if found {
			if deleted {
				return nil, nil
			}
			if !isPtr {
				return val, nil
			}
			return db.readSystemValueLogPointer(ptr)
		}
	}
	return db.GetSystem(key)
}

func (db *DB) readSystemValueLogPointer(ptr page.ValuePtr) ([]byte, error) {
	if db == nil || db.valueLogManager == nil {
		return nil, ErrClosed
	}
	_ = db.RefreshValueLogSet()
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		return nil, errors.New("treedb: missing value-log set")
	}
	defer func() { _ = db.valueLogManager.Release(set) }()
	val, err := newValueReader(set).Read(ptr)
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), val...), nil
}

// LookupSystemTemplateDefIncludingStaged resolves templateID checking pending
// staged StageSystemOps batches before falling back to LookupSystemTemplateDef.
func (db *DB) LookupSystemTemplateDefIncludingStaged(templateID uint64) ([]byte, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if templateID == 0 {
		return nil, templ.ErrMissingTemplate
	}
	if db.stagedSystemOpsCount.Load() > 0 || db.stagedSystemOpsInFlightCount.Load() > 0 {
		defKey := SystemTemplateDefKey(templateID)
		var (
			found    bool
			foundOp  SystemKVOp
			chunkOps map[uint32][]byte
		)
		scanBatches := func(batches []stagedSystemOpBatch) {
			for bi := len(batches) - 1; bi >= 0; bi-- {
				ops := batches[bi].ops
				for oi := len(ops) - 1; oi >= 0; oi-- {
					op := ops[oi]
					if !found && bytes.Equal(op.Key, defKey) {
						found = true
						foundOp = op
						if !op.Delete && !op.IsPointer {
							foundOp.Value = append([]byte(nil), op.Value...)
						}
						continue
					}
					if !op.Delete && !op.IsPointer {
						if cid, idx, ok := parseSystemTemplateChunkKey(op.Key); ok && cid == templateID {
							if chunkOps == nil {
								chunkOps = make(map[uint32][]byte, 4)
							}
							if _, exists := chunkOps[idx]; !exists {
								chunkOps[idx] = append([]byte(nil), op.Value...)
							}
						}
					}
				}
			}
		}
		db.stagedSystemOpsMu.Lock()
		scanBatches(db.stagedSystemOps)
		for fi := len(db.stagedSystemOpsInFlight) - 1; fi >= 0; fi-- {
			scanBatches(db.stagedSystemOpsInFlight[fi].batches)
		}
		db.stagedSystemOpsMu.Unlock()
		if found {
			if foundOp.Delete {
				return nil, templ.ErrMissingTemplate
			}
			if foundOp.IsPointer {
				return db.readSystemValueLogPointer(foundOp.ValuePtr)
			}
			if len(foundOp.Value) == 0 {
				return nil, fmt.Errorf("treedb: template %d empty staged inline entry", templateID)
			}
			switch foundOp.Value[0] {
			case SystemDictEncodingInline:
				return append([]byte(nil), foundOp.Value[1:]...), nil
			case SystemDictEncodingChunked:
				chunkCount, totalLen, wantSum, err := DecodeSystemDictChunkHeader(foundOp.Value)
				if err != nil {
					return nil, err
				}
				out := make([]byte, 0, totalLen)
				for i := uint32(0); i < chunkCount; i++ {
					part, ok := chunkOps[i]
					if !ok {
						return nil, fmt.Errorf("treedb: staged template %d missing chunk %d/%d", templateID, i, chunkCount)
					}
					out = append(out, part...)
				}
				if uint32(len(out)) != totalLen || sha256.Sum256(out) != wantSum {
					return nil, fmt.Errorf("treedb: staged template %d chunk mismatch", templateID)
				}
				return out, nil
			}
		}
	}
	return db.LookupSystemTemplateDef(templateID)
}

// HasPendingStagedSystemOps reports whether uncommitted staged SystemRootPageID
// mutations are queued in memory waiting to be piggybacked onto a commit.
func (db *DB) HasPendingStagedSystemOps() bool {
	return db != nil && db.stagedSystemOpsCount.Load() > 0
}

// HasUnsyncedSystemOps reports whether any piggybacked SystemRootPageID
// mutations are in-flight or committed without a durability sync and are
// awaiting sync before activation.
func (db *DB) HasUnsyncedSystemOps() bool {
	return db != nil && (db.stagedSystemSyncWaitersCount.Load() > 0 || db.stagedSystemInFlightUnsynced.Load() > 0)
}

// HasStagedSystemOps reports whether any staged SystemRootPageID mutations are
// queued for piggybacking or awaiting durability sync before activation.
func (db *DB) HasStagedSystemOps() bool {
	if db == nil {
		return false
	}
	if db.stagedSystemOpsCount.Load() > 0 || db.stagedSystemSyncWaitersCount.Load() > 0 {
		return true
	}
	db.stagedSystemOpsMu.Lock()
	has := len(db.stagedSystemOps) > 0 || len(db.stagedSystemSyncWaiters) > 0
	db.stagedSystemOpsMu.Unlock()
	return has
}

func (db *DB) removeInFlightStagedSystemOpsLocked(token uint64) []func() {
	if token == 0 || len(db.stagedSystemOpsInFlight) == 0 {
		return nil
	}
	var barriers []func()
	kept := db.stagedSystemOpsInFlight[:0]
	for _, entry := range db.stagedSystemOpsInFlight {
		if entry.token == token {
			barriers = append(barriers, entry.barriers...)
		} else {
			kept = append(kept, entry)
		}
	}
	if len(kept) == 0 {
		db.stagedSystemOpsInFlight = nil
	} else {
		db.stagedSystemOpsInFlight = kept
	}
	db.stagedSystemOpsInFlightCount.Store(int32(len(db.stagedSystemOpsInFlight)))
	return barriers
}

func (db *DB) drainStagedSystemOps() ([]stagedSystemOpBatch, uint64) {
	if db == nil || db.stagedSystemOpsCount.Load() == 0 {
		return nil, 0
	}
	db.stagedSystemOpsMu.Lock()
	if len(db.stagedSystemOps) == 0 {
		db.updateStagedSystemOpsCountLocked()
		db.stagedSystemOpsMu.Unlock()
		return nil, 0
	}
	drained := db.stagedSystemOps
	db.stagedSystemOps = nil
	db.stagedSystemOpsInFlightSeq++
	token := db.stagedSystemOpsInFlightSeq
	db.stagedSystemOpsInFlight = append(db.stagedSystemOpsInFlight, inFlightStagedSystemOps{
		token:   token,
		batches: drained,
	})
	db.stagedSystemOpsInFlightCount.Store(int32(len(db.stagedSystemOpsInFlight)))
	db.updateStagedSystemOpsCountLocked()
	db.stagedSystemOpsMu.Unlock()
	return drained, token
}

func (db *DB) requeueStagedSystemOpBatches(batches []stagedSystemOpBatch, token uint64) {
	if db == nil || (len(batches) == 0 && token == 0) {
		return
	}
	db.stagedSystemOpsMu.Lock()
	barriers := db.removeInFlightStagedSystemOpsLocked(token)
	if len(batches) == 0 && len(barriers) == 0 {
		db.stagedSystemOpsMu.Unlock()
		return
	}
	if db.closing.Load() {
		db.stagedSystemOpsMu.Unlock()
		db.releaseStagedSystemOpBatchPins(batches)
		return
	}
	combined := make([]stagedSystemOpBatch, 0, len(batches)+len(barriers)+len(db.stagedSystemOps))
	combined = append(combined, batches...)
	for _, fn := range barriers {
		if fn != nil {
			combined = append(combined, stagedSystemOpBatch{onDurable: fn})
		}
	}
	combined = append(combined, db.stagedSystemOps...)
	db.stagedSystemOps = combined
	db.updateStagedSystemOpsCountLocked()
	db.stagedSystemOpsMu.Unlock()
}

func (db *DB) releaseStagedSystemOpBatchPins(batches []stagedSystemOpBatch) {
	if db == nil || len(batches) == 0 {
		return
	}
	var merged map[page.ValuePtr]int64
	for _, b := range batches {
		for ptr, count := range b.pendingPtrs {
			if merged == nil {
				merged = make(map[page.ValuePtr]int64, len(b.pendingPtrs))
			}
			merged[ptr] += count
		}
	}
	if len(merged) > 0 {
		db.releasePendingValueLogAppendPtrCounts(merged)
	}
}

func flattenStagedSystemOpBatches(batches []stagedSystemOpBatch) []SystemKVOp {
	total := 0
	for _, b := range batches {
		total += len(b.ops)
	}
	all := make([]SystemKVOp, 0, total)
	for _, b := range batches {
		all = append(all, b.ops...)
	}
	return all
}

func runStagedSystemCallbacks(cbs []func()) {
	for _, fn := range cbs {
		if fn != nil {
			fn()
		}
	}
}

func (db *DB) advanceStagedSystemDurableSeqLocked(commitSeq uint64) uint64 {
	cur := db.stagedSystemDurableSeq.Load()
	if commitSeq > cur {
		db.stagedSystemDurableSeq.Store(commitSeq)
		return commitSeq
	}
	return cur
}

func (db *DB) drainStagedSyncWaitersLocked(throughSeq uint64) []func() {
	if len(db.stagedSystemSyncWaiters) == 0 {
		db.stagedSystemSyncWaitersCount.Store(0)
		return nil
	}
	var ready []func()
	kept := db.stagedSystemSyncWaiters[:0]
	for _, w := range db.stagedSystemSyncWaiters {
		if w.commitSeq <= throughSeq {
			if w.onDurable != nil {
				ready = append(ready, w.onDurable)
			}
		} else {
			kept = append(kept, w)
		}
	}
	if len(kept) == 0 {
		db.stagedSystemSyncWaiters = nil
	} else {
		db.stagedSystemSyncWaiters = kept
	}
	db.stagedSystemSyncWaitersCount.Store(int32(len(db.stagedSystemSyncWaiters)))
	return ready
}

func (db *DB) completeStagedSystemOpBatches(batches []stagedSystemOpBatch, token uint64, commitSeq uint64, physicallyDurable bool) {
	if db == nil || (len(batches) == 0 && token == 0) {
		return
	}
	db.releaseStagedSystemOpBatchPins(batches)
	if !db.requiresSyncForSystemDictActivation() {
		var barriers []func()
		if token != 0 {
			db.stagedSystemOpsMu.Lock()
			barriers = db.removeInFlightStagedSystemOpsLocked(token)
			db.stagedSystemOpsMu.Unlock()
		}
		cbs := make([]func(), 0, len(batches)+len(barriers))
		for _, b := range batches {
			if b.onDurable != nil {
				cbs = append(cbs, b.onDurable)
			}
		}
		cbs = append(cbs, barriers...)
		runStagedSystemCallbacks(cbs)
		return
	}
	db.stagedSystemOpsMu.Lock()
	barriers := db.removeInFlightStagedSystemOpsLocked(token)
	durableSeq := db.stagedSystemDurableSeq.Load()
	if physicallyDurable {
		durableSeq = db.advanceStagedSystemDurableSeqLocked(commitSeq)
	}
	if physicallyDurable || durableSeq >= commitSeq {
		// Dispatch older unsynced sync waiters before this commit's callbacks
		// so activation strictly preserves commit order.
		ready := db.drainStagedSyncWaitersLocked(durableSeq)
		for _, b := range batches {
			if b.onDurable != nil {
				ready = append(ready, b.onDurable)
			}
		}
		ready = append(ready, barriers...)
		db.stagedSystemOpsMu.Unlock()
		runStagedSystemCallbacks(ready)
		return
	}
	for _, b := range batches {
		if b.onDurable != nil {
			db.stagedSystemSyncWaiters = append(db.stagedSystemSyncWaiters, stagedSystemSyncWaiter{
				commitSeq: commitSeq,
				onDurable: b.onDurable,
			})
		}
	}
	for _, fn := range barriers {
		if fn != nil {
			db.stagedSystemSyncWaiters = append(db.stagedSystemSyncWaiters, stagedSystemSyncWaiter{
				commitSeq: commitSeq,
				onDurable: fn,
			})
		}
	}
	db.stagedSystemSyncWaitersCount.Store(int32(len(db.stagedSystemSyncWaiters)))
	db.stagedSystemOpsMu.Unlock()
}

func (db *DB) notifySystemOpsSyncedThrough(commitSeq uint64) {
	if db == nil || commitSeq == 0 {
		return
	}
	db.stagedSystemOpsMu.Lock()
	durableSeq := db.advanceStagedSystemDurableSeqLocked(commitSeq)
	ready := db.drainStagedSyncWaitersLocked(durableSeq)
	db.stagedSystemOpsMu.Unlock()
	runStagedSystemCallbacks(ready)
}

func (db *DB) clearStagedSystemOpsOnClose() {
	if db == nil {
		return
	}
	db.stagedSystemOpsMu.Lock()
	drained := db.stagedSystemOps
	db.stagedSystemOps = nil
	db.stagedSystemOpsInFlight = nil
	db.stagedSystemSyncWaiters = nil
	db.updateStagedSystemOpsCountLocked()
	db.stagedSystemOpsInFlightCount.Store(0)
	db.stagedSystemSyncWaitersCount.Store(0)
	db.stagedSystemOpsMu.Unlock()
	db.releaseStagedSystemOpBatchPins(drained)
}

func (db *DB) preparePiggybackedSystemOpsLocked(baseSystemRoot, baseSeq uint64, sync bool, alloc zipper.PageAllocator) (*piggybackedSystemOps, error) {
	drained, token := db.drainStagedSystemOps()
	if len(drained) == 0 {
		return nil, nil
	}
	allOps := flattenStagedSystemOpBatches(drained)
	sortedOps, hasPointer, hasDelete := normalizeSystemKVOps(allOps)
	if len(sortedOps) == 0 {
		db.completeStagedSystemOpBatches(drained, token, baseSeq, sync)
		return nil, nil
	}
	if err := db.validateDirectSystemOpReferencesLocked(baseSystemRoot, sortedOps); err != nil {
		db.requeueStagedSystemOpBatches(drained, token)
		return nil, err
	}
	if sync && hasPointer {
		if err := db.syncSystemValueLogWriterIfOpen(); err != nil {
			db.requeueStagedSystemOpBatches(drained, token)
			return nil, err
		}
	}
	systemOpts := systemRootOrderedPublishOptions(db)
	touchesCollectionDescriptors := false
	for _, op := range sortedOps {
		if bytes.HasPrefix(op.Key, collectionRootDescriptorPrefixBytes) ||
			bytes.HasPrefix(op.Key, collectionRootOverlayDescriptorPrefixBytes) {
			touchesCollectionDescriptors = true
			break
		}
	}
	trackValueLogRefs := ((hasPointer || hasDelete || touchesCollectionDescriptors) && db.valueLogRefTracker != nil) ||
		systemOpts.outerLeavesInValueLog ||
		(db.indexOuterLeavesInValueLog && (db.indexSystemLeavesInPager || touchesCollectionDescriptors))
	iter := newSystemKVOpIterator(sortedOps)
	newSystemRoot, retired, metrics, touchedValueLogSegments, vlogRefDelta, err := db.publishOrderedRootDeltaIteratorWithValueLogRefsAndAllocator(
		baseSystemRoot, iter, systemOpts, baseSeq, trackValueLogRefs, true, alloc,
	)
	if err != nil {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
		db.requeueStagedSystemOpBatches(drained, token)
		return nil, err
	}
	if vlogRefDelta != nil && (touchesCollectionDescriptors || vlogRefDelta.requiresCandidateProjection) {
		vlogRefDelta.requiresCandidateProjection = true
		vlogRefDelta.leafPtrsExact = false
		vlogRefDelta.leafPtrsMultiRoot = false
		vlogRefDelta.leafPtrsOrderedGroupVerified = false
		vlogRefDelta.leafAddedPtrs = vlogRefDelta.leafAddedPtrs[:0]
		vlogRefDelta.leafRetiredPtrs = vlogRefDelta.leafRetiredPtrs[:0]
	}
	hasTemplateDef := false
	for _, op := range sortedOps {
		if !op.Delete && bytes.HasPrefix(op.Key, systemTemplateDefPrefix) {
			hasTemplateDef = true
			break
		}
	}
	inFlightUnsynced := db.requiresSyncForSystemDictActivation()
	if inFlightUnsynced {
		db.stagedSystemInFlightUnsynced.Add(1)
	}
	return &piggybackedSystemOps{
		batches:                 drained,
		inFlightToken:           token,
		newSystemRoot:           newSystemRoot,
		retired:                 retired,
		metrics:                 metrics,
		touchedValueLogSegments: touchedValueLogSegments,
		vlogRefDelta:            vlogRefDelta,
		hasPointer:              hasPointer,
		hasTemplateDef:          hasTemplateDef,
		inFlightUnsynced:        inFlightUnsynced,
	}, nil
}

func (db *DB) commitPiggybackedSystemOps(p *piggybackedSystemOps, commitSeq uint64, synced bool) {
	if db == nil || p == nil {
		return
	}
	if p.hasTemplateDef {
		db.EnsureSystemTemplateLookup()
	}
	db.completeStagedSystemOpBatches(p.batches, p.inFlightToken, commitSeq, synced)
	if p.inFlightUnsynced {
		p.inFlightUnsynced = false
		db.stagedSystemInFlightUnsynced.Add(-1)
	}
	p.batches = nil
	p.inFlightToken = 0
}

func (db *DB) requeuePiggybackedSystemOps(p *piggybackedSystemOps) {
	if db == nil || p == nil || (len(p.batches) == 0 && p.inFlightToken == 0) {
		return
	}
	if p.inFlightUnsynced {
		p.inFlightUnsynced = false
		db.stagedSystemInFlightUnsynced.Add(-1)
	}
	if p.vlogRefDelta != nil {
		releaseValueLogRefDelta(p.vlogRefDelta)
		p.vlogRefDelta = nil
	}
	db.requeueStagedSystemOpBatches(p.batches, p.inFlightToken)
	p.batches = nil
	p.inFlightToken = 0
}

// flushStagedSystemOpsDirect commits pending staged ops without invoking
// systemRootMutationFence (used by direct/legacy Checkpoint callers that
// already own flush serialization and have no private COW basis to refresh).
func (db *DB) flushStagedSystemOpsDirect(sync bool) error {
	return db.flushStagedSystemOpsDirectContext(context.Background(), sync)
}

func (db *DB) flushStagedSystemOpsDirectContext(ctx context.Context, sync bool) error {
	if db == nil || db.stagedSystemOpsCount.Load() == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	drained, token := db.drainStagedSystemOps()
	if len(drained) == 0 {
		return nil
	}
	inFlight := db.requiresSyncForSystemDictActivation()
	if inFlight {
		db.stagedSystemInFlightUnsynced.Add(1)
		defer db.stagedSystemInFlightUnsynced.Add(-1)
	}
	allOps := flattenStagedSystemOpBatches(drained)
	if len(allOps) == 0 {
		db.mu.RLock()
		curSeq := db.meta.CommitSeq
		db.mu.RUnlock()
		db.completeStagedSystemOpBatches(drained, token, curSeq, false)
		return nil
	}
	commitSeq, accepted, physicallyDurable, err := db.applySystemOpsDirectWithCommitSeqContext(ctx, allOps, sync)
	if accepted {
		db.completeStagedSystemOpBatches(drained, token, commitSeq, physicallyDurable)
	} else {
		db.requeueStagedSystemOpBatches(drained, token)
	}
	return err
}

// FlushStagedSystemOps commits any pending staged SystemRootPageID mutations
// (when no user flush or checkpoint has piggybacked them yet) and, when sync is
// true, ensures any earlier unsynced piggybacked mutations are synced before
// invoking their activation callbacks.
func (db *DB) FlushStagedSystemOps(sync bool) error {
	if db == nil {
		return ErrClosed
	}
	if db.closing.Load() {
		return ErrClosed
	}
	if db.readOnly {
		return ErrReadOnly
	}
	if db.stagedSystemOpsCount.Load() > 0 {
		var finish func() error
		if begin := db.systemRootMutationFenceFn(); begin != nil {
			var fenceErr error
			finish, fenceErr = begin()
			if fenceErr != nil {
				return fenceErr
			}
		}
		drained, token := db.drainStagedSystemOps()
		var err error
		if len(drained) > 0 {
			inFlight := db.requiresSyncForSystemDictActivation()
			if inFlight {
				db.stagedSystemInFlightUnsynced.Add(1)
			}
			allOps := flattenStagedSystemOpBatches(drained)
			if len(allOps) == 0 {
				db.mu.RLock()
				curSeq := db.meta.CommitSeq
				db.mu.RUnlock()
				db.completeStagedSystemOpBatches(drained, token, curSeq, false)
			} else {
				commitSeq, accepted, physicallyDurable, applyErr := db.applySystemOpsDirectWithCommitSeq(allOps, sync)
				if accepted {
					db.completeStagedSystemOpBatches(drained, token, commitSeq, physicallyDurable)
				} else {
					db.requeueStagedSystemOpBatches(drained, token)
				}
				err = applyErr
			}
			if inFlight {
				db.stagedSystemInFlightUnsynced.Add(-1)
			}
		}
		if finish != nil {
			err = errors.Join(err, finish())
		}
		if err != nil {
			return err
		}
	}
	if !sync {
		return nil
	}
	db.stagedSystemOpsMu.Lock()
	var maxWaiterSeq uint64
	for _, w := range db.stagedSystemSyncWaiters {
		if w.commitSeq > maxWaiterSeq {
			maxWaiterSeq = w.commitSeq
		}
	}
	db.stagedSystemOpsMu.Unlock()
	if maxWaiterSeq == 0 {
		return nil
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if db.closing.Load() {
		return ErrClosed
	}
	if runtime := db.rootPublication; runtime != nil && runtime.coordinator != nil {
		if err := runtime.coordinator.WaitThrough(context.Background(), maxWaiterSeq); err != nil {
			return publicRootPublicationErrorV1(err)
		}
		db.notifySystemOpsSyncedThrough(maxWaiterSeq)
		return nil
	}
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil {
		return ErrClosed
	}
	if err := idx.pager.Sync(); err != nil {
		return err
	}
	db.notifySystemOpsSyncedThrough(maxWaiterSeq)
	return nil
}

// EvictSystemDictCache removes the given dictionary IDs from the DB's
// in-memory dictionary byte cache and the global value-log zstd codec cache.
// Holding systemMetaCacheMu and advancing systemMetaGCEpoch ensures concurrent
// uncached lookups that read a pre-GC snapshot cannot resurrect deleted entries.
func (db *DB) EvictSystemDictCache(dictIDs []uint64) {
	if db == nil || len(dictIDs) == 0 {
		return
	}
	db.systemMetaCacheMu.Lock()
	db.systemMetaGCEpoch.Add(1)
	for _, id := range dictIDs {
		if id != 0 {
			db.systemDictCache.Delete(id)
		}
	}
	valuelog.EvictDictCodecs(dictIDs)
	db.systemMetaCacheMu.Unlock()
}

// EvictSystemTemplateCache removes the given template IDs from the DB's
// in-memory template byte cache and the value-log manager's decoded template
// definition cache. Holding systemMetaCacheMu and advancing systemMetaGCEpoch
// ensures concurrent uncached lookups cannot resurrect deleted entries.
func (db *DB) EvictSystemTemplateCache(templateIDs []uint64) {
	if db == nil || len(templateIDs) == 0 {
		return
	}
	db.systemMetaCacheMu.Lock()
	db.systemMetaGCEpoch.Add(1)
	for _, id := range templateIDs {
		if id != 0 {
			db.systemTemplateCache.Delete(id)
		}
	}
	if db.valueLogManager != nil {
		db.valueLogManager.EvictTemplateDefs(templateIDs)
	}
	db.systemMetaCacheMu.Unlock()
}

func normalizeSystemKVOps(ops []SystemKVOp) ([]SystemKVOp, bool, bool) {
	type indexedOp struct {
		op  SystemKVOp
		idx int
	}
	list := make([]indexedOp, len(ops))
	for i, op := range ops {
		list[i] = indexedOp{op: op, idx: i}
	}
	sort.Slice(list, func(i, j int) bool {
		if cmp := bytes.Compare(list[i].op.Key, list[j].op.Key); cmp != 0 {
			return cmp < 0
		}
		return list[i].idx < list[j].idx
	})
	out := make([]SystemKVOp, 0, len(list))
	hasPointer := false
	hasDelete := false
	for i := 0; i < len(list); i++ {
		if i+1 < len(list) && bytes.Equal(list[i].op.Key, list[i+1].op.Key) {
			continue
		}
		op := list[i].op
		if op.Delete {
			hasDelete = true
		} else if op.IsPointer {
			hasPointer = true
		}
		out = append(out, op)
	}
	return out, hasPointer, hasDelete
}

type systemKVOpIterator struct {
	ops []SystemKVOp
	idx int
}

func newSystemKVOpIterator(ops []SystemKVOp) *systemKVOpIterator {
	return &systemKVOpIterator{ops: ops, idx: 0}
}

func (it *systemKVOpIterator) Seek(key []byte) {
	it.idx = sort.Search(len(it.ops), func(i int) bool {
		return bytes.Compare(it.ops[i].Key, key) >= 0
	})
}

func (it *systemKVOpIterator) Valid() bool {
	return it != nil && it.idx >= 0 && it.idx < len(it.ops)
}

func (it *systemKVOpIterator) Next() {
	if it != nil && it.idx < len(it.ops) {
		it.idx++
	}
}

func (it *systemKVOpIterator) Key() []byte {
	if !it.Valid() {
		return nil
	}
	return append([]byte(nil), it.ops[it.idx].Key...)
}

func (it *systemKVOpIterator) Value() []byte {
	if !it.Valid() || it.ops[it.idx].Delete || it.ops[it.idx].IsPointer {
		return nil
	}
	return append([]byte(nil), it.ops[it.idx].Value...)
}

func (it *systemKVOpIterator) KeyCopy(dst []byte) []byte {
	if !it.Valid() {
		return dst
	}
	return append(dst[:0], it.ops[it.idx].Key...)
}

func (it *systemKVOpIterator) ValueCopy(dst []byte) []byte {
	if !it.Valid() || it.ops[it.idx].Delete || it.ops[it.idx].IsPointer {
		return dst[:0]
	}
	return append(dst[:0], it.ops[it.idx].Value...)
}

func (it *systemKVOpIterator) UnsafeKey() []byte {
	if !it.Valid() {
		return nil
	}
	return it.ops[it.idx].Key
}

func (it *systemKVOpIterator) UnsafeValue() []byte {
	if !it.Valid() || it.ops[it.idx].Delete || it.ops[it.idx].IsPointer {
		return nil
	}
	return it.ops[it.idx].Value
}

func (it *systemKVOpIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	if !it.Valid() {
		return nil, page.ValuePtr{}, 0
	}
	op := it.ops[it.idx]
	if op.Delete {
		return nil, page.ValuePtr{}, node.FlagTombstone
	}
	if op.IsPointer {
		return nil, op.ValuePtr, node.FlagPointer
	}
	return op.Value, page.ValuePtr{}, node.FlagInline
}

func (it *systemKVOpIterator) IsDeleted() bool {
	return it.Valid() && it.ops[it.idx].Delete
}

func (it *systemKVOpIterator) Error() error { return nil }
func (it *systemKVOpIterator) Close() error { return nil }
func (it *systemKVOpIterator) Domain() (start, end []byte) {
	return nil, nil
}

var _ iterator.UnsafeIterator = (*systemKVOpIterator)(nil)
