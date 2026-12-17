package collections

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

// Request-local output of the existing index-family owner; not a new publisher.
type nativeTextIndexDDL struct {
	create *TextIndexDefinition
	drop   string
	stats  TextIndexBackfillStats
}

// nativePendingTextBackfill is strictly transient in-memory build coordination
// state for an O(1)-COW native CREATE TEXT INDEX. It is never persisted into
// CollectionMeta or commitlog payloads; PrepareBuild materializes the 7 text-v2
// physical roots via buildTextV2PhysicalRootsInGroup and PrepareHandoff clears
// it from the successor collection and domains.
type nativePendingTextBackfill struct {
	indexName string
	def       TextIndexDefinition
	done      chan struct{}
	closeOnce sync.Once

	mu       sync.Mutex
	built    bool
	stats    TextIndexBackfillStats
	roots    map[string]uint64 // relative domain name -> physical rootID
	buildErr error
	sealErr  error
}

var testHookBeforeNativePendingTextBuild atomic.Pointer[func()]

func (p *nativePendingTextBackfill) signalDone(err error) {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.sealErr = err
		p.mu.Unlock()
		close(p.done)
	})
}

func (p *nativePendingTextBackfill) completionErr() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sealErr != nil {
		return p.sealErr
	}
	return p.buildErr
}

func (p *nativePendingTextBackfill) wait(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		<-p.done
		return p.completionErr()
	}
	select {
	case <-p.done:
		return p.completionErr()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *nativePendingTextBackfill) getStats() TextIndexBackfillStats {
	if p == nil {
		return TextIndexBackfillStats{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// errNativePendingTextBackfill is a typed internal sentinel returned by
// prepared-writer paths (which may hold caller-owned bulk/preimage locks) so
// they can unwind all locks and COW leases before waiting on <-done and retrying.
type errNativePendingTextBackfill struct {
	pending *nativePendingTextBackfill
}

func (e errNativePendingTextBackfill) Error() string {
	return "collections: waiting for pending native text index backfill"
}

func (c *Collection) nativeMutateTextIndex(request *nativeTextIndexDDL) (*CollectionMeta, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if err := c.nativeJSON.db.PrepareNativeProducer(); err != nil {
		return nil, err
	}
	unlock := c.lockVectorIndexMutation()
	defer unlock()
	return c.nativeJSON.mutateIndexFamilies(c, c.name, nil, nil, false, nil, "", request)
}

// Recognize the exact maintained root families without allocating root names in
// the publication callback. V1 and V2 declarations never share interpretations.
func nativeTextDomain(name string) (index string, v2 bool, ok bool) {
	family, index, ok := strings.Cut(name, "/")
	if !ok {
		return "", false, false
	}
	switch family {
	case "text-index", "text-state", "text-stats":
		return index, false, true
	case "text-v2-docid", "text-v2-docmap", "text-v2-terms", "text-v2-posting-blocks", "text-v2-norm-blocks", "text-v2-positions", "text-v2-generations":
		return index, true, true
	}
	return "", false, false
}

func nativeTextDomainDeclared(meta CollectionMeta, name string) bool {
	index, v2, ok := nativeTextDomain(name)
	if !ok {
		return false
	}
	def, found := findTextIndex(meta.TextIndexes, index)
	return found && (def.Version == TextIndexVersionV2) == v2
}

// prepareNativeTextPendingBackfill admits only O(1) (< 4 KiB) descriptor and
// coordinator metadata against the caller's COW operation lease, deferring full
// corpus cold-root construction to PrepareBuild's Exact Seal.
func prepareNativeTextPendingBackfill(meta CollectionMeta, def TextIndexDefinition, admit func(uint64) error) ([]nativeJSONDomainChange, *nativePendingTextBackfill, error) {
	fullNames := collectionTextRootNamesForDefinition(meta.Name, def)
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativePendingTextBackfill{}))) +
		memtable.COWAllocationCharge(uint64(len(fullNames))*uint64(unsafe.Sizeof(nativeJSONDomainChange{})))
	for _, full := range fullNames {
		rel := strings.TrimPrefix(full, meta.Name+"/")
		charge += memtable.COWAllocationCharge(uint64(len(rel)))
	}
	if err := admit(charge); err != nil {
		return nil, nil, fmt.Errorf("collections: native text backfill coordinator: %w", err)
	}
	changes := make([]nativeJSONDomainChange, 0, len(fullNames))
	for _, full := range fullNames {
		policy, err := collectionRootStoragePolicy(meta, full)
		if err != nil {
			return nil, nil, err
		}
		changes = append(changes, nativeJSONDomainChange{
			name:   strings.TrimPrefix(full, meta.Name+"/"),
			policy: policy,
		})
	}
	pending := &nativePendingTextBackfill{
		indexName: def.Name,
		def:       def,
		done:      make(chan struct{}),
	}
	return changes, pending, nil
}

// materializeOnce builds all 7 text-v2 physical roots once inside PrepareBuild's
// RootPublicationBuildGroup from the collection's immutable primary + templates
// domains at basis (merging baseRoot + any pre-DDL unflushed COWRoot layers).
func (p *nativePendingTextBackfill) materializeOnce(
	group *backenddb.RootPublicationBuildGroup,
	basis *backenddb.Snapshot,
	c *nativeCollectionState,
) (map[string]uint64, error) {
	p.mu.Lock()
	if p.built {
		roots, err := p.roots, p.buildErr
		p.mu.Unlock()
		return roots, err
	}
	p.mu.Unlock()

	if group == nil || basis == nil || c == nil || c.schema == nil || c.schema.meta == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if hookPtr := testHookBeforeNativePendingTextBuild.Load(); hookPtr != nil && *hookPtr != nil {
		(*hookPtr)()
	}
	meta := *c.schema.meta
	plannerOpts, err := collectionPlannerOptions(meta)
	if err != nil {
		return nil, err
	}
	readLeaf, closeLeafReader := makeNativeColdLeafReader(basis)
	defer closeLeafReader()
	if normalizedDocumentFormat(plannerOpts.documentFormat) == DocumentFormatTemplateV1 {
		if tmplDomain, ok := c.domains.Get("templates"); ok && tmplDomain != nil {
			tmplRead, err := newNativeDomainRead(tmplDomain, basis)
			if err != nil {
				return nil, err
			}
			var tmplSeq *valuelog.SequentialReader
			if st := basis.State(); st != nil && st.ValueLogSet != nil {
				tmplSeq = st.ValueLogSet.NewSequentialReader()
				defer tmplSeq.Close()
			}
			var tmplScratch nativeDomainReadScratch
			plannerOpts.templateResolver = &nativeTemplateResolver{
				read: func(key []byte) ([]byte, error) {
					entry, err := tmplRead.getEntry(key, &tmplScratch, readLeaf)
					if err != nil {
						return nil, err
					}
					return resolveNativeColdEntryValue(basis, tmplSeq, entry, nil)
				},
				admit: func(uint64) error { return nil },
			}
		}
	}

	var primaryIter iterator.UnsafeIterator
	if primaryDomain, ok := c.domains.Get("primary"); ok && primaryDomain != nil {
		primRead, err := newNativeDomainRead(primaryDomain, basis)
		if err != nil {
			return nil, err
		}
		coldIt := newNativeDomainColdIterator(primRead, basis, readLeaf)
		defer func() { _ = coldIt.Close() }()
		primaryIter = coldIt
	}

	res, err := buildTextV2PhysicalRootsInGroup(context.Background(), group, textV2ColdBackfillInput{
		PrimaryIter:          primaryIter,
		Meta:                 meta,
		Def:                  p.def,
		PlannerOpts:          plannerOpts,
		CheckInlineThreshold: true,
	})
	if err != nil {
		group.MarkNativeSemanticBuildRecoveryRequired()
		p.mu.Lock()
		p.built = true
		p.buildErr = err
		p.mu.Unlock()
		return nil, err
	}

	prefix := meta.Name + "/"
	roots := make(map[string]uint64, len(res.RootNames))
	for i, fullName := range res.RootNames {
		roots[strings.TrimPrefix(fullName, prefix)] = res.RootIDs[i]
	}

	p.mu.Lock()
	p.built = true
	p.stats = res.Stats
	p.roots = roots
	p.mu.Unlock()
	return roots, nil
}

func resolveNativeColdEntryValue(basis *backenddb.Snapshot, seq *valuelog.SequentialReader, entry node.LeafEntry, dst []byte) ([]byte, error) {
	if entry.Flags&node.FlagPointer != 0 {
		if seq != nil {
			return seq.ReadAppend(entry.ValuePtr, dst[:0])
		}
		state := basis.State()
		if state == nil || state.ValueLogSet == nil {
			return nil, backenddb.ErrClosed
		}
		return state.ValueLogSet.ReadAppend(entry.ValuePtr, dst[:0])
	}
	return append(dst[:0], entry.Value...), nil
}

func makeNativeColdLeafReader(basis *backenddb.Snapshot) (func(page.LeafLogPtr, []byte) ([]byte, error), func()) {
	var leafSeq *valuelog.SequentialReader
	if st := basis.State(); st != nil && st.ValueLogSet != nil {
		leafSeq = st.ValueLogSet.NewSequentialReader()
	}
	readFn := func(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
		if leafSeq != nil {
			return leafSeq.ReadAppend(ptr.ValuePtr(), dst[:0])
		}
		state := basis.State()
		if state == nil || state.ValueLogSet == nil {
			return nil, backenddb.ErrClosed
		}
		return state.ValueLogSet.ReadAppend(ptr.ValuePtr(), dst[:0])
	}
	closeFn := func() {
		if leafSeq != nil {
			leafSeq.Close()
		}
	}
	return readFn, closeFn
}

// nativeDomainColdIterator streams live entries in strictly ascending key order
// across a nativeDomainRead (merging pending + captured COWRoots + baseRoot)
// without COW admission overhead during PrepareBuild.
type nativeDomainColdIterator struct {
	basis    *backenddb.Snapshot
	valSeq   *valuelog.SequentialReader
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)
	cursor   nativeDomainCursor
	scratch  nativeDomainReadScratch
	keyBuf   []byte
	valBuf   []byte
	valid    bool
	err      error
}

func newNativeDomainColdIterator(read nativeDomainRead, basis *backenddb.Snapshot, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) *nativeDomainColdIterator {
	it := &nativeDomainColdIterator{basis: basis, readLeaf: readLeaf}
	if st := basis.State(); st != nil && st.ValueLogSet != nil {
		it.valSeq = st.ValueLogSet.NewSequentialReader()
	}
	it.cursor.read = read
	it.advance(nil, false)
	return it
}

func (it *nativeDomainColdIterator) advance(start []byte, forward bool) {
	it.valid = false
	if it.err != nil {
		return
	}
	noAdmit := func(uint64) error { return nil }
	for {
		entry, found, err := it.cursor.read.seekWithCursor(start, nil, &it.scratch, it.readLeaf, false, nil, &it.cursor, forward, noAdmit)
		if err != nil {
			it.err = err
			return
		}
		if !found {
			return
		}
		it.keyBuf = append(it.keyBuf[:0], entry.Key...)
		if entry.Flags&node.FlagTombstone != 0 {
			start = append(it.keyBuf, 0)
			forward = true
			continue
		}
		val, err := resolveNativeColdEntryValue(it.basis, it.valSeq, entry, it.valBuf)
		if err != nil {
			it.err = err
			return
		}
		it.valBuf = val
		it.valid = true
		return
	}
}

func (it *nativeDomainColdIterator) Valid() bool               { return it.valid && it.err == nil }
func (it *nativeDomainColdIterator) Next()                     { if it.valid { it.advance(append(it.keyBuf, 0), true) } }
func (it *nativeDomainColdIterator) Seek(key []byte)           { it.advance(key, false) }
func (it *nativeDomainColdIterator) Key() []byte               { return it.keyBuf }
func (it *nativeDomainColdIterator) Value() []byte             { return it.valBuf }
func (it *nativeDomainColdIterator) UnsafeKey() []byte         { return it.keyBuf }
func (it *nativeDomainColdIterator) UnsafeValue() []byte       { return it.valBuf }
func (it *nativeDomainColdIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	return it.valBuf, page.ValuePtr{}, node.FlagInline
}
func (it *nativeDomainColdIterator) KeyCopy(dst []byte) []byte   { return append(dst, it.keyBuf...) }
func (it *nativeDomainColdIterator) ValueCopy(dst []byte) []byte { return append(dst, it.valBuf...) }
func (it *nativeDomainColdIterator) IsDeleted() bool             { return false }
func (it *nativeDomainColdIterator) Error() error                { return it.err }
func (it *nativeDomainColdIterator) Domain() ([]byte, []byte)    { return nil, nil }
func (it *nativeDomainColdIterator) Close() error {
	it.valid = false
	if it.valSeq != nil {
		it.valSeq.Close()
		it.valSeq = nil
	}
	it.cursor.close()
	return nil
}

var _ iterator.UnsafeIterator = (*nativeDomainColdIterator)(nil)

// waitForPendingTextBackfillIfNeeded checks whether read observes an in-flight
// nativePendingTextBackfill matching indexName (or any pending backfill when
// indexName == ""). If so, it closes read and waits on <-done (respecting ctx)
// so callers can recapture without holding locks or COW leases.
func waitForPendingTextBackfillIfNeeded(ctx context.Context, read *NativeJSONRead, indexName string) (waited bool, err error) {
	if read == nil || read.collection == nil || read.collection.pendingTextBackfill == nil {
		return false, nil
	}
	pending := read.collection.pendingTextBackfill
	if indexName != "" && pending.indexName != indexName {
		return false, nil
	}
	if closeErr := read.Close(); closeErr != nil {
		return true, closeErr
	}
	return true, pending.wait(ctx)
}
