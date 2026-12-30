package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"sync"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

const (
	nativeCommittedTemplateCacheMaxEntries    = 256
	nativeCommittedTemplateCacheMaxRecordSize = templateV1ImmutableCacheMaxSz
	nativeCommittedTemplateCacheMaxTotalBytes = 4 << 20
)

type nativeCommittedTemplateCache struct {
	mu            sync.RWMutex
	byID          map[templateV1IDCacheKey]*templateV1Template
	byHash        map[templateV1HashCacheKey]*templateV1Template
	retainedByTpl map[*templateV1Template]uint64
	retainedBytes uint64
}

var globalNativeCommittedTemplateCache nativeCommittedTemplateCache

func nativeTemplateEstimatedRawBytes(tpl *templateV1Template) int {
	if tpl == nil {
		return 0
	}
	n := len(templateV1RecordMagic) + templateV1UvarintLen(uint64(len(tpl.fields)))
	for _, f := range tpl.fields {
		n += templateV1UvarintLen(uint64(len(f))) + len(f)
	}
	return n
}

func (c *nativeCommittedTemplateCache) lookupID(domain templateV1DomainCacheKey, id uint64) (*templateV1Template, bool) {
	c.mu.RLock()
	tpl := c.byID[templateV1IDCacheKey{domain: domain, id: id}]
	c.mu.RUnlock()
	return tpl, tpl != nil
}

func (c *nativeCommittedTemplateCache) lookupHash(domain templateV1DomainCacheKey, hash [32]byte) (*templateV1Template, bool) {
	c.mu.RLock()
	tpl := c.byHash[templateV1HashCacheKey{domain: domain, hash: hash}]
	c.mu.RUnlock()
	return tpl, tpl != nil
}

func (c *nativeCommittedTemplateCache) resetLocked() {
	c.byID = make(map[templateV1IDCacheKey]*templateV1Template, 32)
	c.byHash = make(map[templateV1HashCacheKey]*templateV1Template, 32)
	c.retainedByTpl = make(map[*templateV1Template]uint64, 32)
	c.retainedBytes = 0
}

func (c *nativeCommittedTemplateCache) storeID(domain templateV1DomainCacheKey, tpl *templateV1Template) {
	if tpl == nil || tpl.id == 0 || nativeTemplateEstimatedRawBytes(tpl) > nativeCommittedTemplateCacheMaxRecordSize {
		return
	}
	entryBytes := nativeTemplateRetainedCharge(tpl)
	if entryBytes > nativeCommittedTemplateCacheMaxTotalBytes {
		return
	}
	key := templateV1IDCacheKey{domain: domain, id: tpl.id}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byID != nil {
		if _, exists := c.byID[key]; exists {
			return
		}
	}
	addBytes := entryBytes
	if c.retainedByTpl != nil {
		if _, counted := c.retainedByTpl[tpl]; counted {
			addBytes = 0
		}
	}
	if c.byID == nil || len(c.byID) >= nativeCommittedTemplateCacheMaxEntries || (addBytes > 0 && c.retainedBytes+addBytes > nativeCommittedTemplateCacheMaxTotalBytes) {
		c.resetLocked()
		addBytes = entryBytes
	}
	c.byID[key] = tpl
	if addBytes > 0 {
		c.retainedByTpl[tpl] = addBytes
		c.retainedBytes += addBytes
	}
}

func (c *nativeCommittedTemplateCache) storeHash(domain templateV1DomainCacheKey, tpl *templateV1Template) {
	if tpl == nil || tpl.id == 0 || nativeTemplateEstimatedRawBytes(tpl) > nativeCommittedTemplateCacheMaxRecordSize {
		return
	}
	entryBytes := nativeTemplateRetainedCharge(tpl)
	if entryBytes > nativeCommittedTemplateCacheMaxTotalBytes {
		return
	}
	key := templateV1HashCacheKey{domain: domain, hash: tpl.hash}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byHash != nil {
		if _, exists := c.byHash[key]; exists {
			return
		}
	}
	addBytes := entryBytes
	if c.retainedByTpl != nil {
		if _, counted := c.retainedByTpl[tpl]; counted {
			addBytes = 0
		}
	}
	if c.byHash == nil || len(c.byHash) >= nativeCommittedTemplateCacheMaxEntries || (addBytes > 0 && c.retainedBytes+addBytes > nativeCommittedTemplateCacheMaxTotalBytes) {
		c.resetLocked()
		addBytes = entryBytes
	}
	c.byHash[key] = tpl
	if addBytes > 0 {
		c.retainedByTpl[tpl] = addBytes
		c.retainedBytes += addBytes
	}
}

// nativeExternalResizableValueAllocator is an optional fast-path interface on
// NativeSemanticAllocator implementations (such as COWBudget-backed adapters)
// that returns a value-type COWExternalLease supporting Resize() without heap
// allocating a *COWExternalLease. Callers must fall back to AdmitNativeBytes(0)
// when not implemented and must NEVER call non-resizable AcquireExternalValue(0)
// before Resize().
type nativeExternalResizableValueAllocator interface {
	AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error)
}

type nativeResizableTempLease struct {
	val    memtable.COWExternalLease
	ptr    *memtable.COWExternalLease
	charge uint64
	useVal bool
}

func (l *nativeResizableTempLease) acquire(alloc backenddb.NativeSemanticAllocator) error {
	if alloc == nil {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if resAlloc, ok := alloc.(nativeExternalResizableValueAllocator); ok {
		v, err := resAlloc.AcquireExternalResizableValue(0)
		if err != nil {
			return err
		}
		l.val = v
		l.useVal = true
		return nil
	}
	p, err := alloc.AdmitNativeBytes(0)
	if err != nil {
		return err
	}
	l.ptr = p
	return nil
}

func (l *nativeResizableTempLease) admit(n uint64) error {
	if n > ^uint64(0)-l.charge {
		return memtable.ErrCOWCapacity
	}
	next := l.charge + n
	var err error
	if l.useVal {
		err = l.val.Resize(next)
	} else {
		err = l.ptr.Resize(next)
	}
	if err != nil {
		return err
	}
	l.charge = next
	return nil
}

func (l *nativeResizableTempLease) close() {
	if l.useVal {
		l.val.Close()
		l.useVal = false
	} else if l.ptr != nil {
		l.ptr.Close()
		l.ptr = nil
	}
}

// This resolver binds to its caller's exact captured templates domain; misses
// spend that same operation's admission and immutable committed templates may
// be reused from globalNativeCommittedTemplateCache while preserving exact
// dependency tracking and separating 0x02 ID lookups from verified 0x01 hash
// lookups. The maintained preparation resolver overlays new IDs.
type nativeTemplateResolver struct {
	read           func([]byte) ([]byte, error)
	admit          func(uint64) error
	probe          *NativeJSONRead
	tempLease      *nativeResizableTempLease
	txn            *NativeJSONTxn
	binding        *nativeJSONTxnBinding
	domainKey      templateV1DomainCacheKey
	hasDomainKey   bool
	localByID      [4]*templateV1Template
	localIDCount   int
	localByHash    [4]*templateV1Template
	localHashCount int
}

func (r *nativeTemplateResolver) admitBytes(n uint64) error {
	if r.admit != nil {
		return r.admit(n)
	}
	if r.tempLease != nil {
		return r.tempLease.admit(n)
	}
	if r.txn != nil && r.binding != nil {
		return r.txn.admitStage(r.binding, n)
	}
	return nil
}

func (r *nativeTemplateResolver) readKey(key []byte) ([]byte, *memtable.COWExternalLease, error) {
	if r.read != nil {
		raw, err := r.read(key)
		return raw, nil, err
	}
	if r.txn != nil && r.binding != nil {
		namespace := r.binding.namespace()
		namespace.Domain = 2
		if err := r.txn.trackDependency(namespace, txnhistory.PointEffect, key, nil); err != nil {
			return nil, nil, err
		}
		raw, err := r.binding.probe.templateValue(key, r.admitBytes)
		return raw, nil, err
	}
	if r.probe != nil {
		if r.tempLease != nil {
			return r.probe.templateValueViewWithTempLease(key, r.tempLease)
		}
		raw, err := r.probe.templateValue(key, r.admit)
		return raw, nil, err
	}
	return nil, nil, errTemplateV1MissingResolver
}

func (r *nativeTemplateResolver) findLocalByID(id uint64) *templateV1Template {
	for i := 0; i < r.localIDCount; i++ {
		if r.localByID[i].id == id {
			return r.localByID[i]
		}
	}
	return nil
}

func (r *nativeTemplateResolver) findLocalByHash(hash [32]byte) *templateV1Template {
	for i := 0; i < r.localHashCount; i++ {
		if r.localByHash[i].hash == hash {
			return r.localByHash[i]
		}
	}
	return nil
}

func (r *nativeTemplateResolver) rememberLocalByID(tpl *templateV1Template) {
	if tpl == nil || r.localIDCount >= len(r.localByID) || r.findLocalByID(tpl.id) != nil {
		return
	}
	r.localByID[r.localIDCount] = tpl
	r.localIDCount++
}

func (r *nativeTemplateResolver) rememberLocalByHash(tpl *templateV1Template) {
	if tpl == nil || r.localHashCount >= len(r.localByHash) || r.findLocalByHash(tpl.hash) != nil {
		return
	}
	r.localByHash[r.localHashCount] = tpl
	r.localHashCount++
}

func (r *nativeTemplateResolver) trackTemplateKey(key []byte) error {
	if r.txn == nil || r.binding == nil {
		return nil
	}
	ns := r.binding.namespace()
	ns.Domain = 2
	return r.txn.trackDependency(ns, txnhistory.PointEffect, key, nil)
}

func nativeTemplateParseCharge(source int) (uint64, error) {
	// Each field consumes at least a length byte; include its owned string header,
	// bytes, parsed record and decoder's object/map entry backing. Two original
	// resolver maps may grow while their old buckets remain live. Record count is
	// bounded by the input envelope's 32-byte hash + length + TD1T header.
	if source < 0 {
		return 0, memtable.ErrCOWCapacity
	}
	n := uint64(source)
	field := uint64(unsafe.Sizeof(string(""))) + 8
	record := 3*uint64(unsafe.Sizeof(templateV1Record{})) + uint64(unsafe.Sizeof(templateV1Template{})) + 4*768
	if n > ^uint64(0)/(field+8) {
		return 0, memtable.ErrCOWCapacity
	}
	amount := memtable.COWAllocationCharge(n * (field + 8))
	count := n/38 + 1
	if count > ^uint64(0)/record {
		return 0, memtable.ErrCOWCapacity
	}
	extra := memtable.COWAllocationCharge(count * record)
	if extra > ^uint64(0)-amount {
		return 0, memtable.ErrCOWCapacity
	}
	return amount + extra, nil
}

// nativeTemplateRecordParseCharge computes the conservative parse charge for a
// single TD1T template record of length recordLen.
func nativeTemplateRecordParseCharge(recordLen int) (uint64, error) {
	if recordLen < 0 {
		return 0, memtable.ErrCOWCapacity
	}
	n := uint64(recordLen)
	field := uint64(unsafe.Sizeof(string(""))) + 8
	record := 3*uint64(unsafe.Sizeof(templateV1Record{})) + uint64(unsafe.Sizeof(templateV1Template{})) + 4*768
	if n > ^uint64(0)/(field+8) {
		return 0, memtable.ErrCOWCapacity
	}
	amount := memtable.COWAllocationCharge(n * (field + 8))
	extra := memtable.COWAllocationCharge(record)
	if extra > ^uint64(0)-amount {
		return 0, memtable.ErrCOWCapacity
	}
	return amount + extra, nil
}

// nativeTemplateEnvelopeScanDedup scans one TD1E envelope header without
// allocating in the common case (<=4 unique inline templates per batch). It
// returns the count of unseen inline TD1T records, their conservative parse
// charge, and the trailing TD1H/TD1D document payload byte length.
func nativeTemplateEnvelopeScanDedup(raw []byte, seen *templateV1SeenRawRecords) (unseenRecords int, parseCharge uint64, docBytes uint64, err error) {
	pos := 0
	if !consumeMagic(raw, &pos, templateV1InputMagic) {
		return 0, 0, 0, nil
	}
	templateCount, rErr := readTemplateV1Uvarint(raw, &pos)
	if rErr != nil || templateCount > uint64((len(raw)-pos)/38) {
		fallback, cErr := nativeTemplateParseCharge(len(raw))
		return 0, fallback, 0, cErr
	}
	limit := int(^uint(0) >> 1)
	recSliceElem := 3 * uint64(unsafe.Sizeof(templateV1Record{}))
	for i := uint64(0); i < templateCount; i++ {
		if len(raw)-pos < 32 {
			fallback, cErr := nativeTemplateParseCharge(len(raw))
			return unseenRecords, fallback, 0, cErr
		}
		var hash [32]byte
		copy(hash[:], raw[pos:pos+32])
		pos += 32
		recordLen, lenErr := readTemplateV1Uvarint(raw, &pos)
		if lenErr != nil || recordLen > uint64(len(raw)-pos) {
			fallback, cErr := nativeTemplateParseCharge(len(raw))
			return unseenRecords, fallback, 0, cErr
		}
		if recordLen > uint64(limit) {
			return 0, 0, 0, memtable.ErrCOWCapacity
		}
		recordRaw := raw[pos : pos+int(recordLen)]
		pos += int(recordLen)
		if seen != nil && seen.matches(hash, recordRaw) {
			continue
		}
		if seen != nil {
			seen.add(hash, recordRaw)
		}
		if unseenRecords >= limit {
			return 0, 0, 0, memtable.ErrCOWCapacity
		}
		unseenRecords++
		recCharge, cErr := nativeTemplateRecordParseCharge(int(recordLen))
		if cErr != nil {
			return 0, 0, 0, cErr
		}
		extra := recCharge + recSliceElem
		if extra < recCharge {
			return 0, 0, 0, memtable.ErrCOWCapacity
		}
		if extra > ^uint64(0)-parseCharge {
			return 0, 0, 0, memtable.ErrCOWCapacity
		}
		parseCharge += extra
	}
	return unseenRecords, parseCharge, uint64(len(raw) - pos), nil
}

// nativeTemplateBatchParseAndConversionCharge bounds temporary inline TD1T
// record parsing (deduplicated across identical (hash, raw) records matching
// prepareTemplateV1InsertDocumentsWithOptions) separately from the live
// conversion-arena expansion for TD1H/TD1E document bodies.
func nativeTemplateBatchParseAndConversionCharge(documents [][]byte) (parseCharge uint64, conversionCharge uint64, err error) {
	// Any document body <= 0xFFFF/3 bytes cannot reach valuesLen > 0xFFFF even
	// under worst-case 3x nested slotted expansion (2-byte narrow offsets =>
	// <=16x geometric sum of retained >=1.25x arena generations). Larger bodies
	// may trigger 4-byte wide offsets (<=5x output => <=32x retained sum).
	const narrowOnlyMaxDocBytes = 0xFFFF / 3
	var seen templateV1SeenRawRecords
	var arenaUpper uint64
	var maxDoc uint64
	var nonStoredCount uint64

	addDocBody := func(docBytes uint64) error {
		mult := uint64(16)
		if docBytes > narrowOnlyMaxDocBytes {
			mult = 32
		}
		if docBytes > ^uint64(0)/mult || docBytes*mult > ^uint64(0)-arenaUpper {
			return memtable.ErrCOWCapacity
		}
		arenaUpper += docBytes * mult
		if docBytes > maxDoc {
			maxDoc = docBytes
		}
		nonStoredCount++
		return nil
	}

	for _, raw := range documents {
		if len(raw) >= 4 && raw[0] == 'T' && raw[1] == 'D' && raw[2] == '1' {
			switch raw[3] {
			case 'D':
				continue
			case 'H':
				if err := addDocBody(uint64(len(raw))); err != nil {
					return 0, 0, err
				}
				continue
			}
		}
		_, recCharge, docBytes, scanErr := nativeTemplateEnvelopeScanDedup(raw, &seen)
		if scanErr != nil {
			return 0, 0, scanErr
		}
		if recCharge > ^uint64(0)-parseCharge {
			return 0, 0, memtable.ErrCOWCapacity
		}
		parseCharge += recCharge
		if docBytes > 0 {
			if err := addDocBody(docBytes); err != nil {
				return 0, 0, err
			}
		}
	}

	if nonStoredCount > 0 {
		if nonStoredCount > ^uint64(0)/200 {
			return 0, 0, memtable.ErrCOWCapacity
		}
		headerUpper := nonStoredCount * 200
		if headerUpper > ^uint64(0)-arenaUpper {
			return 0, 0, memtable.ErrCOWCapacity
		}
		arenaUpper += headerUpper

		perDocUnit := uint64(unsafe.Sizeof(int(0))) + 1
		workers := uint64(1)
		if len(documents) >= parallelTemplateV1PrepareMin {
			if w := runtime.GOMAXPROCS(0); w > 1 {
				if maxW := len(documents) / 1024; w > maxW {
					w = maxW
				}
				if w > 1 {
					workers = uint64(w)
				}
			}
		}
		if maxDoc > ^uint64(0)/perDocUnit || maxDoc*perDocUnit > ^uint64(0)/workers {
			return 0, 0, memtable.ErrCOWCapacity
		}
		scratchUpper := maxDoc * perDocUnit * workers
		if scratchUpper > ^uint64(0)-arenaUpper {
			return 0, 0, memtable.ErrCOWCapacity
		}
		conversionCharge = memtable.COWAllocationCharge(arenaUpper + scratchUpper)
	}
	return parseCharge, conversionCharge, nil
}
func (r *nativeTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	if tpl := r.findLocalByID(id); tpl != nil {
		return tpl, nil
	}
	if r.hasDomainKey {
		if tpl, ok := globalNativeCommittedTemplateCache.lookupID(r.domainKey, id); ok {
			var keyBuf [1 + binary.MaxVarintLen64]byte
			keyBuf[0] = 0x02
			n := binary.PutUvarint(keyBuf[1:], id)
			if err := r.trackTemplateKey(keyBuf[:1+n]); err != nil {
				return nil, err
			}
			r.rememberLocalByID(tpl)
			return tpl, nil
		}
	}
	if err := r.admitBytes(memtable.COWAllocationCharge(12)); err != nil {
		return nil, err
	}
	var keyBuf [1 + binary.MaxVarintLen64]byte
	keyBuf[0] = 0x02
	n := binary.PutUvarint(keyBuf[1:], id)
	raw, ptrLease, err := r.readKey(keyBuf[:1+n])
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	amount, err := nativeTemplateRecordParseCharge(len(raw))
	if err != nil {
		return nil, err
	}
	if err = r.admitBytes(amount); err != nil {
		return nil, err
	}
	record, err := parseTemplateV1RecordWithID(id, raw)
	if err != nil {
		return nil, err
	}
	if r.hasDomainKey && r.binding != nil && len(r.binding.templateRecords) == 0 && len(raw) <= nativeCommittedTemplateCacheMaxRecordSize {
		globalNativeCommittedTemplateCache.storeID(r.domainKey, record.tpl)
	}
	r.rememberLocalByID(record.tpl)
	return record.tpl, nil
}
func (r *nativeTemplateResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	if tpl := r.findLocalByHash(hash); tpl != nil {
		return tpl, nil
	}
	if r.hasDomainKey {
		if tpl, ok := globalNativeCommittedTemplateCache.lookupHash(r.domainKey, hash); ok {
			var hashKeyBuf [1 + 32]byte
			hashKeyBuf[0] = 0x01
			copy(hashKeyBuf[1:], hash[:])
			if err := r.trackTemplateKey(hashKeyBuf[:]); err != nil {
				return nil, err
			}
			var recKeyBuf [1 + binary.MaxVarintLen64]byte
			recKeyBuf[0] = 0x02
			n := binary.PutUvarint(recKeyBuf[1:], tpl.id)
			if err := r.trackTemplateKey(recKeyBuf[:1+n]); err != nil {
				return nil, err
			}
			r.rememberLocalByHash(tpl)
			r.rememberLocalByID(tpl)
			return tpl, nil
		}
	}
	if err := r.admitBytes(memtable.COWAllocationCharge(33)); err != nil {
		return nil, err
	}
	var hashKeyBuf [1 + 32]byte
	hashKeyBuf[0] = 0x01
	copy(hashKeyBuf[1:], hash[:])
	raw, ptrLease, err := r.readKey(hashKeyBuf[:])
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	id, err := decodeTemplateV1ID(raw)
	if err != nil {
		return nil, err
	}
	tpl, err := r.lookupTemplateV1(id)
	if err != nil {
		return nil, err
	}
	if tpl.hash != hash {
		return nil, errors.New("collections: template-v1 template hash mismatch")
	}
	if r.hasDomainKey && r.binding != nil && len(r.binding.templateRecords) == 0 {
		globalNativeCommittedTemplateCache.storeHash(r.domainKey, tpl)
	}
	r.rememberLocalByHash(tpl)
	return tpl, nil
}
func (r *nativeTemplateResolver) nextTemplateV1ID() (uint64, error) {
	if err := r.admitBytes(memtable.COWAllocationCharge(2)); err != nil {
		return 0, err
	}
	raw, ptrLease, err := r.readKey(templateV1NextIDKey())
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return decodeTemplateV1ID(raw)
}
func (r *NativeJSONRead) templateValue(key []byte, admit func(uint64) error) ([]byte, error) {
	if r.collection == nil {
		return nil, errTemplateV1MissingTemplateRoot
	}
	domain, ok := r.collection.domains.Get("templates")
	if !ok {
		return nil, tree.ErrKeyNotFound
	}
	if domain == nil || domain.refs.Load() <= 0 {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	td := nativeDomainRead{domain: domain, hasBase: domain.baseRoot != 0}
	entry, resolved, err := td.memoryEntry(key)
	if !resolved {
		td, err = newNativeDomainRead(domain, r.capture.Snapshot())
		if err != nil {
			return nil, err
		}
		// The shared metadata-only point reader intentionally omits inline
		// values. Borrow this scope's admitted page scratch instead, then admit
		// and copy the actual value below before another read can reuse it.
		scratch, scratchErr := r.physicalScratch()
		if scratchErr != nil {
			return nil, scratchErr
		}
		entry, err = td.baseEntry(key, scratch, r.readLeaf)
	}
	if err != nil {
		return nil, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		return r.readValue(entry.ValuePtr, admit)
	}
	if err = admit(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
		return nil, err
	}
	return bytes.Clone(entry.Value), nil
}

// templateValueViewWithTempLease returns a zero-clone view for inline template
// entries. Callers MUST hold r.mu, finish reading/decoding the returned slice
// synchronously before any subsequent readLeaf call on r (base inline entries
// are backed by reusable r.scratch.leaf), and MUST NOT retain the slice.
// Pointer-backed values are still allocated and returned with ptrLease.
func (r *NativeJSONRead) templateValueViewWithTempLease(key []byte, lease *nativeResizableTempLease) ([]byte, *memtable.COWExternalLease, error) {
	if r.collection == nil {
		return nil, nil, errTemplateV1MissingTemplateRoot
	}
	domain, ok := r.collection.domains.Get("templates")
	if !ok {
		return nil, nil, tree.ErrKeyNotFound
	}
	if domain == nil || domain.refs.Load() <= 0 {
		return nil, nil, backenddb.ErrNativeSemanticUnsupported
	}
	td := nativeDomainRead{domain: domain, hasBase: domain.baseRoot != 0}
	entry, resolved, err := td.memoryEntry(key)
	if !resolved {
		td, err = newNativeDomainRead(domain, r.capture.Snapshot())
		if err != nil {
			return nil, nil, err
		}
		scratch, scratchErr := r.physicalScratch()
		if scratchErr != nil {
			return nil, nil, scratchErr
		}
		entry, err = td.baseEntry(key, scratch, r.readLeaf)
	}
	if err != nil {
		return nil, nil, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, nil, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		return r.readTemplateValuePointer(entry.ValuePtr)
	}
	if err = lease.admit(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
		return nil, nil, err
	}
	return entry.Value, nil, nil
}
func (r *NativeJSONRead) templateValueWithTempLease(key []byte, lease *nativeResizableTempLease) ([]byte, *memtable.COWExternalLease, error) {
	val, ptrLease, err := r.templateValueViewWithTempLease(key, lease)
	if err != nil || ptrLease != nil {
		return val, ptrLease, err
	}
	return bytes.Clone(val), nil, nil
}

func (r *NativeJSONRead) readTemplateValuePointer(ptr page.ValuePtr) ([]byte, *memtable.COWExternalLease, error) {
	ptrLease, err := r.capture.NativeAllocator().AdmitNativeBytes(0)
	if err != nil {
		return nil, nil, err
	}
	var charge uint64
	val, err := r.readValue(ptr, func(n uint64) error {
		if n > ^uint64(0)-charge {
			return memtable.ErrCOWCapacity
		}
		if err := ptrLease.Resize(charge + n); err != nil {
			return err
		}
		charge += n
		return nil
	})
	if err != nil {
		ptrLease.Close()
		return nil, nil, err
	}
	return val, ptrLease, nil
}

func (r *NativeJSONRead) templateResolver(admit func(uint64) error) templateV1Resolver {
	return &nativeTemplateResolver{probe: r, admit: admit}
}
func (t *NativeJSONTxn) templateOptions(g *nativeJSONTxnBinding, opts collectionOptions) (collectionOptions, error) {
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatTemplateV1 {
		return opts, nil
	}
	if g.templates == nil {
		// The resolver belongs to this same stage; readKey/admitBytes dispatch
		// directly through txn/binding without allocating up-front read/admit
		// closures (only a rare cold cache miss creates a single method value).
		environment := uint64(unsafe.Sizeof(struct {
			entry    uintptr
			resolver *nativeTemplateResolver
		}{}))
		charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeTemplateResolver{}))) + memtable.COWAllocationCharge(environment)
		if err := t.admitStage(g, charge); err != nil {
			return opts, err
		}
		domainKey, hasDomainKey := nativeTemplateDomainCacheKey(g)
		g.templateResolverStorage = nativeTemplateResolver{
			txn:          t,
			binding:      g,
			domainKey:    domainKey,
			hasDomainKey: hasDomainKey,
		}
		g.templates = &g.templateResolverStorage
	}
	opts.templateResolver = g.templates
	opts.allowTemplateV1Stored = g.allowStored
	opts.learnTemplateIDs = g.learnTemplates
	return opts, nil
}
func (t *NativeJSONTxn) prepareTemplateDocuments(g *nativeJSONTxnBinding, documents [][]byte, opts collectionOptions) ([][]byte, collectionOptions, error) {
	var err error
	opts, err = t.templateOptions(g, opts)
	if err != nil {
		return nil, opts, err
	}
	if normalizedDocumentFormat(opts.documentFormat) != DocumentFormatTemplateV1 {
		prepared, _, _, _, err := prepareInsertDocuments(documents, opts)
		return prepared, opts, err
	}
	admit := func(n uint64) error { return t.admitStage(g, n) }
	if err = admitNativeInsertArray(len(documents), uint64(unsafe.Sizeof(int(0)))+uint64(unsafe.Sizeof([]byte{})), admit); err != nil {
		return nil, opts, err
	}
	parseCharge, conversionCharge, chargeErr := nativeTemplateBatchParseAndConversionCharge(documents)
	if chargeErr != nil {
		return nil, opts, chargeErr
	}
	if parseCharge > ^uint64(0)-conversionCharge {
		return nil, opts, memtable.ErrCOWCapacity
	}
	if totalCharge := parseCharge + conversionCharge; totalCharge > 0 {
		if err = admit(totalCharge); err != nil {
			return nil, opts, err
		}
	}
	prepared, records, learned, resolver, err := prepareInsertDocuments(documents, opts)
	if err != nil {
		return nil, opts, err
	}
	if len(records) > 0 {
		if err = admitNativeInsertArray(len(g.templateRecords)+len(records), uint64(unsafe.Sizeof(templateV1Record{})), admit); err != nil {
			return nil, opts, err
		}
		all := make([]templateV1Record, len(g.templateRecords)+len(records))
		copy(all, g.templateRecords)
		copy(all[len(g.templateRecords):], records)
		g.templateRecords = all
	}
	if len(learned) > 0 {
		if err = admitNativeInsertArray(len(g.templateLearned)+len(learned), uint64(unsafe.Sizeof(templateV1LearnedTemplate{})), admit); err != nil {
			return nil, opts, err
		}
		ids := make([]templateV1LearnedTemplate, len(g.templateLearned)+len(learned))
		copy(ids, g.templateLearned)
		copy(ids[len(g.templateLearned):], learned)
		g.templateLearned = ids
	}
	g.templates = resolver
	opts.templateResolver = resolver
	return prepared, opts, nil
}

// Reuse the maintained entry encoder, without creating a legacy run table.
func nativeTemplatePlanEntries(plan *directBufferedInsertPlan, name string, records []templateV1Record, opts collectionOptions, admit func(uint64) error) error {
	if len(records) == 0 {
		return nil
	}
	count := len(records)*2 + 1
	if count <= 0 || count < len(records) {
		return memtable.ErrCOWCapacity
	}
	if err := admitNativeInsertArray(count, uint64(unsafe.Sizeof(directBufferedRootEntry{}))+48, admit); err != nil {
		return err
	}
	if len(name) > int(^uint(0)>>1)-len("/templates") {
		return memtable.ErrCOWCapacity
	}
	if err := admit(memtable.COWAllocationCharge(uint64(len(name) + len("/templates")))); err != nil {
		return err
	}
	if err := admitNativeInsertArray(len(plan.rootNames)+1, uint64(unsafe.Sizeof(string("")))+uint64(unsafe.Sizeof(backenddb.OrderedRootStoragePolicy(0))), admit); err != nil {
		return err
	}
	planner := insertBatchPlanner{options: opts}
	entries, err := planner.directBufferedTemplateRootEntries(records)
	if err != nil {
		return err
	}
	plan.templateRootName = collectionTemplateRootName(name)
	plan.templateEntries = entries
	plan.addRoot(plan.templateRootName, opts.dataStoragePolicy)
	return nil
}

// Same full-source decoded-object/JSON construction allowance used by the
// captured template materializer. A byte bounds one value/header; repeated
// dictionary names must be added separately for each decoded object occurrence.
func nativeTemplateMaterializationCharge(source uint64) (uint64, error) {
	if source > ^uint64(0)/768 {
		return 0, memtable.ErrCOWCapacity
	}
	return memtable.COWAllocationCharge(source * 768), nil
}

type nativeCachedTemplateResolver struct {
	read        *NativeJSONRead
	admit       func(uint64) error
	measureOnly bool
}

func (c *nativeCachedTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	tpl, err := c.read.cachedTemplateV1Locked(id, c.admit)
	if err != nil {
		return nil, err
	}
	if c.measureOnly {
		return tpl, nil
	}
	var nameBytes uint64
	for _, field := range tpl.fields {
		nameBytes += uint64(len(field)) + 1
	}
	amount, err := nativeTemplateMaterializationCharge(nameBytes)
	if err != nil {
		return nil, err
	}
	if err := c.admit(amount); err != nil {
		return nil, err
	}
	return tpl, nil
}

func (c *nativeCachedTemplateResolver) lookupTemplateV1ByHash(hash [32]byte) (*templateV1Template, error) {
	base := c.read.templateResolver(c.admit)
	return base.lookupTemplateV1ByHash(hash)
}

func (c *nativeCachedTemplateResolver) nextTemplateV1ID() (uint64, error) {
	base := c.read.templateResolver(c.admit)
	return base.nextTemplateV1ID()
}

func nativeTemplateRetainedCharge(tpl *templateV1Template) uint64 {
	size := uint64(unsafe.Sizeof(templateV1Template{})) + 32 // map bucket overhead
	size += uint64(len(tpl.fields)) * uint64(unsafe.Sizeof(string("")))
	for _, f := range tpl.fields {
		size += uint64(len(f))
	}
	size += uint64(len(tpl.jsonFieldPrefixBuf))
	size += uint64(len(tpl.jsonFieldPrefixes)) * uint64(unsafe.Sizeof([]byte{}))
	return memtable.COWAllocationCharge(size)
}

// cachedTemplateV1Locked resolves id from the capture-scoped immutable template
// cache, falling back to the captured templates domain on miss and caching the
// parsed template under r.templateCacheLease. Caller must hold r.mu.
func (r *NativeJSONRead) cachedTemplateV1Locked(id uint64, admit func(uint64) error) (*templateV1Template, error) {
	tpl, _, err := r.cachedTemplateV1WithLeaseLocked(id, admit, nil)
	return tpl, err
}

func (r *NativeJSONRead) readTemplateV1WithTempLeaseLocked(id uint64, lease *nativeResizableTempLease) (*templateV1Template, error) {
	if err := lease.admit(memtable.COWAllocationCharge(12)); err != nil {
		return nil, err
	}
	var keyBuf [1 + binary.MaxVarintLen64]byte
	keyBuf[0] = 0x02
	n := binary.PutUvarint(keyBuf[1:], id)
	raw, ptrLease, err := r.templateValueViewWithTempLease(keyBuf[:1+n], lease)
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	amount, err := nativeTemplateRecordParseCharge(len(raw))
	if err != nil {
		return nil, err
	}
	if err = lease.admit(amount); err != nil {
		return nil, err
	}
	record, err := parseTemplateV1RecordWithID(id, raw)
	if err != nil {
		return nil, err
	}
	return record.tpl, nil
}

func (r *NativeJSONRead) readTemplateV1ByHashWithTempLeaseLocked(hash [32]byte, lease *nativeResizableTempLease) (*templateV1Template, error) {
	if err := lease.admit(memtable.COWAllocationCharge(33)); err != nil {
		return nil, err
	}
	var hashKeyBuf [1 + 32]byte
	hashKeyBuf[0] = 0x01
	copy(hashKeyBuf[1:], hash[:])
	raw, ptrLease, err := r.templateValueViewWithTempLease(hashKeyBuf[:], lease)
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return nil, errTemplateV1TemplateNotFound
	}
	if err != nil {
		return nil, err
	}
	id, err := decodeTemplateV1ID(raw)
	if err != nil {
		return nil, err
	}
	tpl, err := r.readTemplateV1WithTempLeaseLocked(id, lease)
	if err != nil {
		return nil, err
	}
	if tpl.hash != hash {
		return nil, errors.New("collections: template-v1 template hash mismatch")
	}
	return tpl, nil
}

func (r *NativeJSONRead) readNextTemplateV1IDWithTempLeaseLocked(lease *nativeResizableTempLease) (uint64, error) {
	if err := lease.admit(memtable.COWAllocationCharge(2)); err != nil {
		return 0, err
	}
	raw, ptrLease, err := r.templateValueViewWithTempLease(templateV1NextIDKey(), lease)
	if ptrLease != nil {
		defer ptrLease.Close()
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return 1, nil
	}
	if err != nil {
		return 0, err
	}
	return decodeTemplateV1ID(raw)
}

func (r *NativeJSONRead) cachedTemplateV1WithLeaseLocked(id uint64, admit func(uint64) error, tempLease *nativeResizableTempLease) (*templateV1Template, bool, error) {
	if tpl, ok := r.lookupCachedTemplateLocked(id); ok {
		return tpl, true, nil
	}
	var (
		tpl *templateV1Template
		err error
	)
	if tempLease != nil {
		tpl, err = r.readTemplateV1WithTempLeaseLocked(id, tempLease)
	} else {
		base := nativeTemplateResolver{probe: r, admit: admit}
		tpl, err = base.lookupTemplateV1(id)
	}
	if err != nil {
		return nil, false, err
	}
	entryCharge := nativeTemplateRetainedCharge(tpl)
	if r.templateCache == nil {
		if !r.inlineTplSet {
			if tempLease != nil {
				if tempLease.useVal {
					if resizeErr := tempLease.val.Resize(entryCharge); resizeErr == nil {
						r.templateCacheLeaseVal = tempLease.val
						r.templateCacheLease = &r.templateCacheLeaseVal
						tempLease.val = memtable.COWExternalLease{}
						tempLease.useVal = false
						tempLease.charge = 0
						r.templateCacheBytes = entryCharge
						r.templateCacheRetainedBytes = entryCharge
						r.inlineTplID = id
						r.inlineTpl = tpl
						r.inlineTplSet = true
						return tpl, true, nil
					}
					return tpl, false, nil
				}
				if tempLease.ptr != nil {
					if resizeErr := tempLease.ptr.Resize(entryCharge); resizeErr == nil {
						r.templateCacheLease = tempLease.ptr
						tempLease.ptr = nil
						tempLease.charge = 0
						r.templateCacheBytes = entryCharge
						r.templateCacheRetainedBytes = entryCharge
						r.inlineTplID = id
						r.inlineTpl = tpl
						r.inlineTplSet = true
						return tpl, true, nil
					}
					return tpl, false, nil
				}
			}
			alloc := r.capture.NativeAllocator()
			if alloc == nil {
				return tpl, false, nil
			}
			if resAlloc, ok := alloc.(nativeExternalResizableValueAllocator); ok {
				leaseVal, leaseErr := resAlloc.AcquireExternalResizableValue(entryCharge)
				if leaseErr == nil {
					r.templateCacheLeaseVal = leaseVal
					r.templateCacheLease = &r.templateCacheLeaseVal
					r.templateCacheBytes = entryCharge
					r.templateCacheRetainedBytes = entryCharge
					r.inlineTplID = id
					r.inlineTpl = tpl
					r.inlineTplSet = true
					return tpl, true, nil
				}
				return tpl, false, nil
			}
			lease, leaseErr := alloc.AdmitNativeBytes(entryCharge)
			if leaseErr == nil {
				r.templateCacheLease = lease
				r.templateCacheBytes = entryCharge
				r.templateCacheRetainedBytes = entryCharge
				r.inlineTplID = id
				r.inlineTpl = tpl
				r.inlineTplSet = true
				return tpl, true, nil
			}
			return tpl, false, nil
		}
		mapOverhead := memtable.COWAllocationCharge(128)
		if entryCharge <= ^uint64(0)-mapOverhead {
			addCharge := mapOverhead + entryCharge
			if r.templateCacheLease != nil && addCharge <= ^uint64(0)-r.templateCacheBytes && addCharge <= ^uint64(0)-r.templateCacheRetainedBytes {
				newTotal := r.templateCacheBytes + addCharge
				if resizeErr := r.templateCacheLease.Resize(newTotal); resizeErr == nil {
					r.templateCacheBytes = newTotal
					r.templateCacheRetainedBytes += addCharge
					r.templateCache = make(map[uint64]*templateV1Template, 8)
					r.templateCache[r.inlineTplID] = r.inlineTpl
					r.templateCache[id] = tpl
					return tpl, true, nil
				}
			}
		}
		return tpl, false, nil
	}
	if entryCharge <= ^uint64(0)-r.templateCacheBytes && entryCharge <= ^uint64(0)-r.templateCacheRetainedBytes {
		newTotal := r.templateCacheBytes + entryCharge
		if resizeErr := r.templateCacheLease.Resize(newTotal); resizeErr == nil {
			r.templateCacheBytes = newTotal
			r.templateCacheRetainedBytes += entryCharge
			r.templateCache[id] = tpl
			return tpl, true, nil
		}
	}
	return tpl, false, nil
}

// lookupTemplateV1 resolves an immutable template definition from this capture,
// reusing the per-capture templateCache on repeated calls.
func (r *NativeJSONRead) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	tpl, _, err := r.lookupTemplateV1Cached(id)
	return tpl, err
}

func (r *NativeJSONRead) lookupTemplateV1Cached(id uint64) (*templateV1Template, bool, error) {
	r.mu.Lock()
	if r.capture == nil || r.closing || r.failure != nil {
		r.mu.Unlock()
		return nil, false, backenddb.ErrClosed
	}
	if tpl, ok := r.lookupCachedTemplateLocked(id); ok {
		r.mu.Unlock()
		return tpl, true, nil
	}
	defer r.mu.Unlock()
	var lease nativeResizableTempLease
	if err := lease.acquire(r.capture.NativeAllocator()); err != nil {
		return nil, false, err
	}
	defer lease.close()
	return r.cachedTemplateV1WithLeaseLocked(id, nil, &lease)
}

// The materializer retains the original exact read capture and caches immutable
// template definitions for the lifetime of this capture under r.templateCacheLease.
// All per-call parser/object/output working storage is operation-owned. Returned
// JSON is an independent caller-owned byte slice before this receipt refunds.
func (r *NativeJSONRead) templateJSON(document []byte) (out []byte, resultErr error) {
	return r.templateJSONAppend(nil, document)
}

var errNativeTemplateFastFallback = errors.New("collections: template-v1 fast materialization fallback")

const nativeTemplateFastWorkMaxBytes = 2 << 20

type nativeFastCachedTemplateResolver struct {
	inlineID  uint64
	inlineTpl *templateV1Template
	inlineSet bool
	cache     map[uint64]*templateV1Template
	remaining uint64
}

func (c *nativeFastCachedTemplateResolver) lookupTemplateV1(id uint64) (*templateV1Template, error) {
	var (
		tpl *templateV1Template
		ok  bool
	)
	if c.inlineSet && c.inlineID == id {
		tpl, ok = c.inlineTpl, true
	} else if c.cache != nil {
		tpl, ok = c.cache[id]
	}
	if !ok {
		return nil, errNativeTemplateFastFallback
	}
	nameBytes := tpl.jsonNameBytes
	if nameBytes == 0 && len(tpl.fields) > 0 {
		for _, field := range tpl.fields {
			nameBytes += uint64(len(field)) + 1
		}
	}
	nameCharge, err := nativeTemplateMaterializationCharge(nameBytes)
	if err != nil || nameCharge > c.remaining {
		return nil, errNativeTemplateFastFallback
	}
	c.remaining -= nameCharge
	return tpl, nil
}

func (c *nativeFastCachedTemplateResolver) lookupTemplateV1ByHash([32]byte) (*templateV1Template, error) {
	return nil, errNativeTemplateFastFallback
}

func (c *nativeFastCachedTemplateResolver) nextTemplateV1ID() (uint64, error) {
	return 0, errNativeTemplateFastFallback
}

var nativeFastCachedTemplateResolverPool = sync.Pool{
	New: func() any {
		return &nativeFastCachedTemplateResolver{}
	},
}

func (r *NativeJSONRead) templateJSONAppend(dst, document []byte) (out []byte, resultErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return nil, backenddb.ErrClosed
	}
	// Fast path: when templates are already cached under r.templateCacheLease,
	// reuse a bounded working allowance inside r.templateCacheLease (serialized
	// by r.mu) so steady-state streaming materialization performs zero
	// COWBudget.mu acquisitions and zero per-call heap allocations for both flat
	// and nested documents. Cache misses or oversized/tight-budget calls fall
	// back cleanly to the per-call admission path below.
	if (r.inlineTplSet || r.templateCache != nil) && r.templateCacheLease != nil {
		if root, parseErr := parseTemplateV1StoredDocument(document); parseErr == nil {
			if tpl, cached := r.lookupCachedTemplateLocked(root.templateID); cached {
				docCharge, chargeErr := nativeTemplateMaterializationCharge(uint64(len(document)))
				if chargeErr == nil {
					nameBytes := tpl.jsonNameBytes
					if nameBytes == 0 && len(tpl.fields) > 0 {
						for _, field := range tpl.fields {
							nameBytes += uint64(len(field)) + 1
						}
					}
					nameCharge, nameErr := nativeTemplateMaterializationCharge(nameBytes)
					if nameErr == nil && nameCharge <= ^uint64(0)-docCharge {
						rootCharge := docCharge + nameCharge
						if rootCharge <= nativeTemplateFastWorkMaxBytes {
							retained := r.templateCacheRetainedBytes
							avail := uint64(0)
							if r.templateCacheBytes > retained {
								avail = r.templateCacheBytes - retained
							}
							if avail < rootCharge {
								wantWork := max(rootCharge*2, 512<<10)
								if wantWork > nativeTemplateFastWorkMaxBytes {
									wantWork = nativeTemplateFastWorkMaxBytes
								}
								if wantWork <= ^uint64(0)-retained {
									newTotal := retained + wantWork
									if newTotal > r.templateCacheBytes {
										if resizeErr := r.templateCacheLease.Resize(newTotal); resizeErr == nil {
											r.templateCacheBytes = newTotal
											avail = wantWork
										}
									}
								}
							}
							if avail >= rootCharge {
								dstMark := len(dst)
								workDst := dst
								if workDst == nil {
									workDst = make([]byte, 0, len(document)*2+32)
								}
								fastRes := nativeFastCachedTemplateResolverPool.Get().(*nativeFastCachedTemplateResolver)
								fastRes.inlineID = r.inlineTplID
								fastRes.inlineTpl = r.inlineTpl
								fastRes.inlineSet = r.inlineTplSet
								fastRes.cache = r.templateCache
								fastRes.remaining = avail - rootCharge
								rendered, renderErr := appendTemplateV1RootWithTemplateJSON(workDst, root, tpl, fastRes)
								fastRes.inlineID = 0
								fastRes.inlineTpl = nil
								fastRes.inlineSet = false
								fastRes.cache = nil
								fastRes.remaining = 0
								nativeFastCachedTemplateResolverPool.Put(fastRes)
								if renderErr == nil {
									return rendered, nil
								}
								if !errors.Is(renderErr, errNativeTemplateFastFallback) {
									return nil, renderErr
								}
								if dst != nil {
									dst = dst[:dstMark]
								}
							}
						}
					}
				}
			}
		}
	}
	var lease nativeResizableTempLease
	if err := lease.acquire(r.capture.NativeAllocator()); err != nil {
		return nil, err
	}
	defer lease.close()
	// Every encoded value consumes a source byte. Keep the bounded admission
	// envelope intact while streaming directly into dst.
	amount, err := nativeTemplateMaterializationCharge(uint64(len(document)))
	if err != nil {
		return nil, err
	}
	if err = lease.admit(amount); err != nil {
		return nil, err
	}
	if dst == nil {
		dst = make([]byte, 0, len(document)*2+32)
	}
	wrapped := nativeCachedTemplateResolver{read: r, admit: lease.admit}
	return appendTemplateV1StoredDocumentJSON(dst, document, &wrapped)
}

func (r *NativeJSONRead) templateJSONLenWithMaxBytes(document []byte, maxBytes int64) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return 0, backenddb.ErrClosed
	}
	var measureLease nativeResizableTempLease
	if err := measureLease.acquire(r.capture.NativeAllocator()); err != nil {
		return 0, err
	}
	defer measureLease.close()
	measureResolver := nativeCachedTemplateResolver{read: r, admit: measureLease.admit, measureOnly: true}
	exactLen, err := templateV1StoredDocumentJSONLen(document, &measureResolver, maxBytes)
	if err != nil {
		return 0, err
	}
	if maxBytes > 0 && exactLen > maxBytes {
		return 0, ErrIndexedRawDocBudgetExceeded
	}
	return exactLen, nil
}

func (r *NativeJSONRead) templateJSONAppendWithMaxBytes(dst, document []byte, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return r.templateJSONAppend(dst, document)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return nil, backenddb.ErrClosed
	}
	// Pass 1 (measurement): use an isolated lease without render-time
	// field-name charges and release it before rendering so templates are
	// never double-charged across the length walk and render walk.
	var measureLease nativeResizableTempLease
	if err := measureLease.acquire(r.capture.NativeAllocator()); err != nil {
		return nil, err
	}
	measureResolver := nativeCachedTemplateResolver{read: r, admit: measureLease.admit, measureOnly: true}
	exactLen, err := templateV1StoredDocumentJSONLen(document, &measureResolver, maxBytes)
	measureLease.close()
	if err != nil {
		return nil, err
	}
	if exactLen > maxBytes {
		return nil, ErrIndexedRawDocBudgetExceeded
	}
	// Pass 2 (render): fresh working-set lease for the render pass only.
	var lease nativeResizableTempLease
	if err := lease.acquire(r.capture.NativeAllocator()); err != nil {
		return nil, err
	}
	defer lease.close()
	amount, err := nativeTemplateMaterializationCharge(uint64(len(document)))
	if err != nil {
		return nil, err
	}
	if err = lease.admit(amount); err != nil {
		return nil, err
	}
	if int64(cap(dst)-len(dst)) < exactLen {
		grown := make([]byte, len(dst), len(dst)+int(exactLen))
		copy(grown, dst)
		dst = grown
	}
	wrapped := nativeCachedTemplateResolver{read: r, admit: lease.admit}
	return appendTemplateV1StoredDocumentJSON(dst, document, &wrapped)
}

func (r *NativeJSONRead) templateJSONProjected(document []byte, projection *documentProjection, stats *DocumentMaterializationStats) (out []byte, resultErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.closing || r.failure != nil {
		return nil, backenddb.ErrClosed
	}
	var lease nativeResizableTempLease
	if err := lease.acquire(r.capture.NativeAllocator()); err != nil {
		return nil, err
	}
	defer lease.close()
	amount, err := nativeTemplateMaterializationCharge(uint64(len(document)))
	if err != nil {
		return nil, err
	}
	if err = lease.admit(amount); err != nil {
		return nil, err
	}
	dst := make([]byte, 0, len(document)*2+32)
	wrapped := nativeCachedTemplateResolver{read: r, admit: lease.admit}
	return appendTemplateV1StoredDocumentJSONProjected(dst, document, &wrapped, projection, stats)
}

// External deterministic TD1D references contain a canonical 32-byte hash,
// unlike stored TD1D references containing a collection-local numeric ID. Lower
// only that envelope distinction, under the original transaction's admission;
// the ordinary batch preparer still resolves, validates and assigns every ID.
func (t *NativeJSONTxn) lowerNativeTemplateDocuments(g *nativeJSONTxnBinding, kind commitlog.CommandKind, ids, documents, sidecarSections [][]byte) ([][]byte, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	admit := func(n uint64) error { return t.admitStage(g, n) }
	limit := int(^uint(0) >> 1)
	// The outer adapter borrows the validated wire section. Decode only after
	// admitting its header backing here; canonical output later owns all bytes.
	if len(sidecarSections) > 1 {
		return nil, errors.New("collections: multiple template record sections")
	}
	var sidecar [][]byte
	if len(sidecarSections) == 1 && len(sidecarSections[0]) != 0 {
		raw := sidecarSections[0]
		count, n := binary.Uvarint(raw)
		if n <= 0 || count > uint64(len(raw)) || count > uint64(limit) {
			return nil, errors.New("collections: malformed template record section")
		}
		if err := admitNativeInsertArray(int(count), uint64(unsafe.Sizeof([]byte{})), admit); err != nil {
			return nil, err
		}
		// The deterministic validator already checked this byte-vector. Borrow
		// its TD1T payloads without a wire-package dependency (that package itself
		// imports collections), and without copying before original admission.
		lengths := n
		payload := n
		for i := uint64(0); i < count; i++ {
			if _, err := readTemplateV1Uvarint(raw, &payload); err != nil {
				return nil, err
			}
		}
		sidecar = make([][]byte, int(count))
		for i := range sidecar {
			size, err := readTemplateV1Uvarint(raw, &lengths)
			if err != nil || size > uint64(len(raw)-payload) {
				return nil, errors.New("collections: malformed template record section")
			}
			sidecar[i] = raw[payload : payload+int(size)]
			payload += int(size)
		}
		if payload != len(raw) {
			return nil, errors.New("collections: trailing template record section bytes")
		}
	}
	recordCapacity := len(sidecar)
	var seenCharge templateV1SeenRawRecords
	for _, document := range documents {
		if hasTemplateV1Magic(document, templateV1StoredMagic) {
			continue
		}
		unseen, amount, _, scanErr := nativeTemplateEnvelopeScanDedup(document, &seenCharge)
		if scanErr != nil {
			return nil, scanErr
		}
		if unseen > limit-recordCapacity {
			return nil, memtable.ErrCOWCapacity
		}
		recordCapacity += unseen
		if amount > 0 {
			if err := admit(amount); err != nil {
				return nil, err
			}
		}
	}
	for _, record := range sidecar {
		amount, err := nativeTemplateRecordParseCharge(len(record))
		if err != nil {
			return nil, err
		}
		if err = admit(amount); err != nil {
			return nil, err
		}
	}
	if err := admitNativeInsertArray(recordCapacity, uint64(unsafe.Sizeof(templateV1Record{})), admit); err != nil {
		return nil, err
	}
	if err := admitNativeInsertArray(len(documents), uint64(unsafe.Sizeof([]byte{})), admit); err != nil {
		return nil, err
	}
	records := make([]templateV1Record, 0, recordCapacity)
	for _, raw := range sidecar {
		record, err := parseTemplateV1Record(raw)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	lowered := make([][]byte, len(documents))
	var seenParse templateV1SeenRawRecords
	for i, document := range documents {
		offset := 0
		if !hasTemplateV1Magic(document, templateV1StoredMagic) {
			parsed, err := parseTemplateV1InsertEnvelopeWithRootMagicDedup(document, templateV1StoredMagic, &seenParse)
			if err != nil {
				return nil, err
			}
			offset = parsed.hashDocumentOffset
			records = append(records, parsed.records...)
		}
		root := document[offset:]
		if len(root) < len(templateV1StoredMagic)+32 {
			return nil, errors.New("collections: malformed external template-v1 hash reference")
		}
		if err := admit(memtable.COWAllocationCharge(uint64(len(root)))); err != nil {
			return nil, err
		}
		lowered[i] = bytes.Clone(root)
		copy(lowered[i][:len(templateV1InsertDocumentMagic)], templateV1InsertDocumentMagic)
	}
	holder := 0
	if kind == commitlog.CommandKindCollectionUpdateBatchByID {
		holder = -1
		for i, id := range ids {
			row, err := t.touchNativeRow(g, id)
			if err != nil {
				return nil, err
			}
			if holder < 0 && row.current != nil {
				holder = i
			}
		}
	}
	if len(records) != 0 && holder >= 0 && holder < len(lowered) {
		// Definitions may have appeared on an absent replacement. Place them once
		// on a matched input so both original preparation and its canonical replay
		// retain the complete batch dictionary regardless of request/ID ordering.
		size := uint64(len(templateV1InputMagic) + binary.MaxVarintLen64 + len(lowered[holder]))
		for _, record := range records {
			extra := uint64(32+binary.MaxVarintLen64) + uint64(len(record.raw))
			if extra > ^uint64(0)-size {
				return nil, memtable.ErrCOWCapacity
			}
			size += extra
		}
		if size > uint64(limit) {
			return nil, memtable.ErrCOWCapacity
		}
		if err := admit(memtable.COWAllocationCharge(size)); err != nil {
			return nil, err
		}
		// Reserve the entire upper bound at once: the general encoder's small
		// initial capacity may grow while the old output is still live.
		out := make([]byte, 0, int(size))
		out = append(out, templateV1InputMagic...)
		out = appendTemplateV1Uvarint(out, uint64(len(records)))
		for _, record := range records {
			out = append(out, record.hash[:]...)
			out = appendTemplateV1Uvarint(out, uint64(len(record.raw)))
			out = append(out, record.raw...)
		}
		lowered[holder] = append(out, lowered[holder]...)
	}
	return lowered, nil
}
