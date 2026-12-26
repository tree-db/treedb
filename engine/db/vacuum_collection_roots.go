package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/bulk"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

const (
	vacuumCollectionRootDescriptorPrefix        = "collections/root/"
	vacuumCollectionRootOverlayDescriptorPrefix = "collections/root-overlay/"
)

var (
	vacuumCollectionRootDescriptorPrefixBytes        = []byte(vacuumCollectionRootDescriptorPrefix)
	vacuumCollectionRootOverlayDescriptorPrefixBytes = []byte(vacuumCollectionRootOverlayDescriptorPrefix)
	ErrCollectionRootDescriptorBudget                = errors.New("db: collection root descriptor budget exceeded")
)

type vacuumCollectionRootDescriptor struct {
	key       []byte
	rootID    uint64
	rootIDs   []uint64
	rootIndex int
}

type vacuumCollectionRootReplacement struct {
	key   []byte
	value []byte
}

type collectionToken struct {
	indexGenerationID uint64
	systemRootPageID  uint64
	commitSeq         uint64
	publishEpoch      uint64
}

type collectionEntry struct {
	key           []byte
	sourceRootIDs []uint64
	clonedRootIDs []uint64
}

type collectionBasis struct {
	snapshot     *Snapshot
	token        collectionToken
	entries      []collectionEntry
	byKey        map[string]int
	destRefCount map[uint64]int

	// sourceToDest deduplicates aliases within one accepted basis. destPages
	// owns every destination page allocated for a cloned root so dropped clones
	// can be returned to the destination allocator during adjacent reconciliation.
	sourceToDest map[uint64]uint64
	destPages    map[uint64][]uint64
}

func (b *collectionBasis) splitsSharedRoot(oldUserRoot, oldSysRoot, newUserRoot, newSysRoot uint64) bool {
	if b == nil {
		return false
	}
	if dest, ok := b.sourceToDest[oldUserRoot]; ok && dest != newUserRoot {
		return true
	}
	if dest, ok := b.sourceToDest[oldSysRoot]; ok && dest != newSysRoot {
		return true
	}
	seenDest := make(map[uint64]uint64, len(b.sourceToDest))
	for src, dst := range b.sourceToDest {
		if prevSrc, dup := seenDest[dst]; dup && prevSrc != src {
			return true
		}
		seenDest[dst] = src
	}
	for _, entry := range b.entries {
		if len(entry.sourceRootIDs) != len(entry.clonedRootIDs) {
			return true
		}
		for i, src := range entry.sourceRootIDs {
			dst := entry.clonedRootIDs[i]
			if mapped, ok := b.sourceToDest[src]; ok && mapped != dst {
				return true
			}
			if src == oldUserRoot && dst != newUserRoot {
				return true
			}
			if src == oldSysRoot && dst != newSysRoot {
				return true
			}
		}
	}
	return false
}

type collectionRootCloneFunc func(sourceRootID uint64) (destRootID uint64, allocatedPages []uint64, err error)
type collectionRootCloneWithKeyFunc func(descriptorKey []byte, rootIndex int, sourceRootID uint64) (destRootID uint64, allocatedPages []uint64, err error)
type collectionRootReclaimFunc func(destRootID uint64, allocatedPages []uint64) error

type vacuumCollectionRootRewriteFunc func(vacuumCollectionRootDescriptor) (uint64, error)

type collectionRootDescriptorShapeError struct {
	key     []byte
	length  int
	overlay bool
}

func (e *collectionRootDescriptorShapeError) Error() string {
	if e == nil {
		return "vacuum: malformed collection root descriptor"
	}
	if e.overlay {
		return fmt.Sprintf("vacuum: collection root overlay descriptor %q has malformed root id list length %d", string(e.key), e.length)
	}
	return fmt.Sprintf("vacuum: collection root descriptor %q has malformed root id length %d", string(e.key), e.length)
}

func isCollectionRootDescriptorShapeError(err error) bool {
	var shapeErr *collectionRootDescriptorShapeError
	return errors.As(err, &shapeErr)
}

type vacuumAllocator interface {
	Alloc(hint uint64) (uint64, error)
}

type vacuumCollectionAllocator interface {
	vacuumAllocator
	Free(id uint64) error
}

type vacuumRecordingAllocator struct {
	base        vacuumCollectionAllocator
	pages       []uint64
	inlinePages [16]uint64
}

func newVacuumRecordingAllocator(base vacuumCollectionAllocator) *vacuumRecordingAllocator {
	a := &vacuumRecordingAllocator{base: base}
	a.pages = a.inlinePages[:0]
	return a
}

func (a *vacuumRecordingAllocator) Free(id uint64) error {
	if a == nil || a.base == nil {
		return errors.New("vacuum: missing recording allocator")
	}
	if err := a.base.Free(id); err != nil {
		return err
	}
	for i := len(a.pages) - 1; i >= 0; i-- {
		if a.pages[i] == id {
			last := len(a.pages) - 1
			a.pages[i] = a.pages[last]
			a.pages = a.pages[:last]
			break
		}
	}
	return nil
}

func (a *vacuumRecordingAllocator) Alloc(hint uint64) (uint64, error) {
	if a == nil || a.base == nil {
		return 0, errors.New("vacuum: missing recording allocator")
	}
	id, err := a.base.Alloc(hint)
	if err == nil {
		a.pages = append(a.pages, id)
	}
	return id, err
}

type vacuumUnsafeToReader interface {
	ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error)
}

type vacuumUnsafeAppendReader interface {
	ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error)
}

func vacuumCollectionRootDescriptorPrefixEnd() []byte {
	return vacuumDescriptorPrefixEnd(vacuumCollectionRootDescriptorPrefixBytes)
}

func vacuumCollectionRootOverlayDescriptorPrefixEnd() []byte {
	return vacuumDescriptorPrefixEnd(vacuumCollectionRootOverlayDescriptorPrefixBytes)
}

func vacuumDescriptorPrefixEnd(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != 0xff {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func vacuumCollectCollectionRootDescriptors(p *pager.Pager, reader tree.ValueLogReader, systemRootID uint64) ([]vacuumCollectionRootDescriptor, error) {
	return vacuumCollectCollectionRootDescriptorsWithContext(context.Background(), p, reader, systemRootID)
}

func vacuumCollectCollectionRootDescriptorsWithContext(ctx context.Context, p *pager.Pager, reader tree.ValueLogReader, systemRootID uint64) ([]vacuumCollectionRootDescriptor, error) {
	entries, err := vacuumCollectCollectionEntriesFromRoot(ctx, p, reader, systemRootID)
	if err != nil {
		return nil, err
	}
	var out []vacuumCollectionRootDescriptor
	for _, entry := range entries {
		for i, rootID := range entry.sourceRootIDs {
			out = append(out, vacuumCollectionRootDescriptor{
				key:       append([]byte(nil), entry.key...),
				rootID:    rootID,
				rootIDs:   append([]uint64(nil), entry.sourceRootIDs...),
				rootIndex: i,
			})
		}
	}
	return out, nil
}

func vacuumCollectCollectionEntries(ctx context.Context, snap *Snapshot) ([]collectionEntry, error) {
	if snap == nil || snap.idx == nil || snap.state == nil {
		return nil, errors.New("vacuum: missing collection snapshot")
	}
	return vacuumCollectCollectionEntriesFromRoot(ctx, snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
}

// CheckPreparedCollectionRootDescriptorBudget rejects pointer-backed
// descriptors and alias topologies before their later root transition can
// require unbounded pointer decoding or candidate projection. The caller must
// hold the ordered-root write lock from this check through publish.
func (db *DB) CheckPreparedCollectionRootDescriptorBudget(maxEntries int, maxBytes int64, maxRootIDs int) error {
	if maxRootIDs <= 0 {
		return ErrCollectionRootDescriptorBudget
	}
	if db == nil || db.closing.Load() {
		return ErrClosed
	}
	idx := db.idx.Load()
	if idx == nil {
		return ErrClosed
	}
	db.mu.RLock()
	root, userRoot := db.meta.SystemRootPageID, db.meta.UserRootPageID
	db.mu.RUnlock()
	return checkCollectionRootDescriptorBudgetFromRootWithTopology(idx.pager, db.valueLogManager, root, userRoot, maxEntries, maxBytes, maxRootIDs)
}

func checkCollectionRootDescriptorBudgetFromRootWithTopology(p *pager.Pager, reader tree.ValueLogReader, root, userRoot uint64, maxEntries int, maxBytes int64, maxRootIDs int) error {
	if maxEntries < 0 || maxBytes < 0 {
		return ErrCollectionRootDescriptorBudget
	}
	if p == nil {
		return errors.New("db: missing pager for collection root descriptor budget")
	}
	if root == 0 {
		return nil
	}
	count := 0
	var size int64
	var rootIDsSeen map[uint64]struct{}
	var rootIDCount int
	if maxRootIDs > 0 {
		rootIDsSeen = make(map[uint64]struct{})
	}
	for _, prefix := range [][]byte{vacuumCollectionRootOverlayDescriptorPrefixBytes, vacuumCollectionRootDescriptorPrefixBytes} {
		overlay := bytes.Equal(prefix, vacuumCollectionRootOverlayDescriptorPrefixBytes)
		it := tree.New(p, reader, root).IteratorWithOptions(prefix, vacuumDescriptorPrefixEnd(prefix), tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		for it.Valid() {
			key := it.UnsafeKey()
			if !bytes.HasPrefix(key, prefix) {
				break
			}
			val, _, flags := it.UnsafeEntry()
			if flags&node.FlagPointer != 0 {
				_ = it.Close()
				return fmt.Errorf("%w: pointer-backed collection root descriptor", ErrCollectionRootDescriptorBudget)
			}
			if (!overlay && len(val) != 8) || len(val)%8 != 0 {
				_ = it.Close()
				return fmt.Errorf("%w: invalid collection root descriptor length %d", ErrCollectionRootDescriptorBudget, len(val))
			}
			// Subtraction avoids integer overflow on malformed or oversized
			// inline catalog entries.
			if count >= maxEntries || int64(len(key)) > maxBytes-size || int64(len(val)) > maxBytes-size-int64(len(key)) {
				_ = it.Close()
				return fmt.Errorf("%w: entries>%d or bytes>%d", ErrCollectionRootDescriptorBudget, maxEntries, maxBytes)
			}
			if rootIDsSeen != nil {
				if len(val)/8 > maxRootIDs-rootIDCount {
					_ = it.Close()
					return fmt.Errorf("%w: more than %d descriptor root IDs", ErrCollectionRootDescriptorBudget, maxRootIDs)
				}
				rootIDCount += len(val) / 8
				for offset := 0; offset < len(val); offset += 8 {
					rootID := binary.BigEndian.Uint64(val[offset:])
					if rootID == 0 {
						continue
					}
					if rootID == root || rootID == userRoot {
						_ = it.Close()
						return fmt.Errorf("%w: descriptor aliases system or user root", ErrCollectionRootDescriptorBudget)
					}
					if _, exists := rootIDsSeen[rootID]; exists {
						_ = it.Close()
						return fmt.Errorf("%w: aliased collection root %d", ErrCollectionRootDescriptorBudget, rootID)
					}
					rootIDsSeen[rootID] = struct{}{}
				}
			}
			count++
			size += int64(len(key) + len(val))
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return err
		}
		if err := it.Close(); err != nil {
			return err
		}
	}
	return nil
}

func vacuumCollectCollectionEntriesFromRoot(ctx context.Context, p *pager.Pager, reader tree.ValueLogReader, systemRootID uint64) ([]collectionEntry, error) {
	return vacuumCollectCollectionEntriesFromRootWithLimits(ctx, p, reader, systemRootID, -1, -1, -1)
}

// A prepared command passes its pre-WAL descriptor census here again before
// the post-WAL collector allocates keys and root-ID slices. Ordinary callers
// retain the unrestricted collector through the wrapper above.
func vacuumCollectCollectionEntriesFromRootWithLimits(ctx context.Context, p *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, maxEntries int, maxBytes int64, maxRootIDs int) ([]collectionEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if p == nil {
		return nil, errors.New("vacuum: missing pager")
	}
	if systemRootID == 0 {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out []collectionEntry
	var pointerScratch []byte
	var copiedBytes int64
	var copiedRootIDs int
	iterReader := reader
	if iterReader != nil {
		if _, hasSession := iterReader.(interface {
			NewLeafLogReadAheadSession() tree.LeafLogReadAheadSession
		}); !hasSession {
			iterReader = newValueReader(iterReader)
		}
		iterReader = withReadAheadCacheAdmission(iterReader)
	}
	// Defer allocating the descriptor ReadAheadWindow (and optional
	// snapshotFrame) until the first pointer-backed descriptor passes budget
	// checks, so inline-only scans allocate neither.
	var descWin *valuelog.ReadAheadWindow
	defer func() {
		if descWin != nil {
			descWin.Reset()
		}
	}()
	descriptorPrefixes := []struct {
		prefix    []byte
		end       []byte
		allowList bool
	}{
		{prefix: vacuumCollectionRootOverlayDescriptorPrefixBytes, end: vacuumCollectionRootOverlayDescriptorPrefixEnd(), allowList: true},
		{prefix: vacuumCollectionRootDescriptorPrefixBytes, end: vacuumCollectionRootDescriptorPrefixEnd()},
	}
	for _, descriptorPrefix := range descriptorPrefixes {
		it := tree.New(p, iterReader, systemRootID).IteratorWithOptions(descriptorPrefix.prefix, descriptorPrefix.end, tree.IteratorOptions{
			Mode: tree.IteratorModePointerProjection,
		})
		for it.Valid() {
			if err := ctx.Err(); err != nil {
				_ = it.Close()
				return nil, err
			}
			key := it.UnsafeKey()
			if !bytes.HasPrefix(key, descriptorPrefix.prefix) {
				break
			}
			val, ptr, flags := it.UnsafeEntry()
			if maxEntries >= 0 {
				if flags&node.FlagPointer != 0 || len(out) >= maxEntries || len(val)%8 != 0 ||
					int64(len(key)) > maxBytes-copiedBytes || int64(len(val)) > maxBytes-copiedBytes-int64(len(key)) ||
					len(val)/8 > maxRootIDs-copiedRootIDs {
					_ = it.Close()
					return nil, ErrCollectionRootDescriptorBudget
				}
				copiedBytes += int64(len(key) + len(val))
				copiedRootIDs += len(val) / 8
			}
			if flags&node.FlagPointer != 0 && descWin == nil {
				if _, ok := reader.(unsafeToWindowReader); ok {
					descWin = newDescriptorReadAheadWindow(reader)
				}
			}
			var err error
			val, pointerScratch, err = vacuumCollectionRootDescriptorValue(reader, key, val, ptr, flags, pointerScratch, descWin)
			if err != nil {
				_ = it.Close()
				return nil, err
			}
			rootIDs, err := decodeCollectionRootDescriptorRootIDs(key, val, descriptorPrefix.allowList)
			if err != nil {
				_ = it.Close()
				return nil, err
			}
			out = append(out, collectionEntry{
				key:           append([]byte(nil), key...),
				sourceRootIDs: append([]uint64(nil), rootIDs...),
			})
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			return nil, err
		}
		if err := it.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func reconcileCollectionBasisEntries(old *collectionBasis, successorEntries []collectionEntry, token collectionToken, clone collectionRootCloneFunc, reclaim collectionRootReclaimFunc) (*collectionBasis, int, error) {
	var cloneWithKey collectionRootCloneWithKeyFunc
	if clone != nil {
		cloneWithKey = func(_ []byte, _ int, sourceRootID uint64) (uint64, []uint64, error) {
			return clone(sourceRootID)
		}
	}
	return reconcileCollectionBasisEntriesWithKey(old, successorEntries, token, cloneWithKey, reclaim)
}

func reconcileCollectionBasisEntriesWithKey(old *collectionBasis, successorEntries []collectionEntry, token collectionToken, clone collectionRootCloneWithKeyFunc, reclaim collectionRootReclaimFunc) (*collectionBasis, int, error) {
	// The caller transfers ownership of the collected catalog. Keep the exact
	// key and root-vector buffers pinned in the basis instead of copying the
	// complete catalog a second time.
	entries := successorEntries
	if !collectionEntriesSorted(entries) {
		sort.Slice(entries, func(i, j int) bool {
			return bytes.Compare(entries[i].key, entries[j].key) < 0
		})
	}
	next := &collectionBasis{
		token:        token,
		entries:      entries,
		byKey:        make(map[string]int, len(entries)),
		destRefCount: make(map[uint64]int, len(entries)),
		sourceToDest: make(map[uint64]uint64, len(entries)),
		destPages:    make(map[uint64][]uint64, len(entries)),
	}
	for i := range next.entries {
		key := collectionEntryKeyString(next.entries[i].key)
		if _, exists := next.byKey[key]; exists {
			return nil, 0, fmt.Errorf("vacuum: duplicate collection descriptor %q", key)
		}
		next.byKey[key] = i
	}

	dirty := collectionBasisDirtyDescriptorCount(old, next)
	unchanged := make([]bool, len(next.entries))
	clonedRootCount := 0
	for i := range next.entries {
		clonedRootCount += len(next.entries[i].sourceRootIDs)
	}
	clonedRoots := make([]uint64, clonedRootCount)
	clonedRootOffset := 0
	for i := range next.entries {
		count := len(next.entries[i].sourceRootIDs)
		if count > 0 {
			next.entries[i].clonedRootIDs = clonedRoots[clonedRootOffset : clonedRootOffset+count]
			clonedRootOffset += count
		}
	}
	sameSourceGeneration := old != nil && old.token.indexGenerationID == next.token.indexGenerationID
	if old != nil {
		for i := range next.entries {
			oldIndex, ok := old.byKey[collectionEntryKeyString(next.entries[i].key)]
			if !ok || oldIndex < 0 || oldIndex >= len(old.entries) {
				continue
			}
			oldEntry := old.entries[oldIndex]
			if !equalRootIDVectors(oldEntry.sourceRootIDs, next.entries[i].sourceRootIDs) {
				continue
			}
			if !sameSourceGeneration && len(next.entries[i].sourceRootIDs) > 0 {
				continue
			}
			if len(oldEntry.clonedRootIDs) != len(oldEntry.sourceRootIDs) {
				return nil, 0, fmt.Errorf("vacuum: descriptor %q has mismatched source/clone vectors", next.entries[i].key)
			}
			unchanged[i] = true
			copy(next.entries[i].clonedRootIDs, oldEntry.clonedRootIDs)
			for rootIndex, sourceRootID := range oldEntry.sourceRootIDs {
				destRootID := oldEntry.clonedRootIDs[rootIndex]
				if sourceRootID == 0 || destRootID == 0 {
					continue
				}
				if existing, ok := next.sourceToDest[sourceRootID]; ok && existing != destRootID {
					return nil, 0, fmt.Errorf("vacuum: aliased source root %d maps to destinations %d and %d", sourceRootID, existing, destRootID)
				}
				next.sourceToDest[sourceRootID] = destRootID
				next.destRefCount[destRootID]++
				if pages, ok := old.destPages[destRootID]; ok {
					next.destPages[destRootID] = pages
				}
			}
		}
	}

	newDestinations := make(map[uint64]struct{})
	cleanupNewDestinations := func() error {
		if reclaim == nil || len(newDestinations) == 0 {
			return nil
		}
		ids := make([]uint64, 0, len(newDestinations))
		for id := range newDestinations {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		var errs []error
		for _, id := range ids {
			if err := reclaim(id, next.destPages[id]); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	for i := range next.entries {
		if unchanged[i] {
			continue
		}
		entry := &next.entries[i]
		for rootIndex, sourceRootID := range entry.sourceRootIDs {
			if sourceRootID == 0 {
				continue
			}
			destRootID, ok := next.sourceToDest[sourceRootID]
			if !ok && sameSourceGeneration && old != nil {
				if reusedDest, reused := old.sourceToDest[sourceRootID]; reused && reusedDest != 0 {
					destRootID = reusedDest
					ok = true
					next.sourceToDest[sourceRootID] = destRootID
					if pages, hasPages := old.destPages[destRootID]; hasPages {
						next.destPages[destRootID] = pages
					}
				}
			}
			if !ok {
				if clone == nil {
					return nil, 0, errors.Join(errors.New("vacuum: missing collection root cloner"), cleanupNewDestinations())
				}
				var pages []uint64
				var err error
				destRootID, pages, err = clone(entry.key, rootIndex, sourceRootID)
				if err != nil {
					return nil, 0, errors.Join(err, cleanupNewDestinations())
				}
				if destRootID == 0 {
					return nil, 0, errors.Join(fmt.Errorf("vacuum: clone of collection root %d returned zero", sourceRootID), cleanupNewDestinations())
				}
				next.sourceToDest[sourceRootID] = destRootID
				alreadyOwned := next.destRefCount[destRootID] > 0 || (old != nil && old.destRefCount[destRootID] > 0)
				if alreadyOwned {
					// Distinct source roots can resolve to the same destination
					// page (for example when coalescing collapses identical
					// child runs under two roots to the same cached dest).
					// A basis owns at most one reference per unique destRootID,
					// so release the redundant acquisition immediately.
					if reclaim != nil {
						if relErr := reclaim(destRootID, pages); relErr != nil {
							return nil, 0, errors.Join(relErr, cleanupNewDestinations())
						}
					}
					if _, hasPages := next.destPages[destRootID]; !hasPages && old != nil {
						if oldPages, okOld := old.destPages[destRootID]; okOld {
							next.destPages[destRootID] = oldPages
						}
					}
				} else {
					// clone transfers ownership of its page list to this basis.
					next.destPages[destRootID] = pages
					newDestinations[destRootID] = struct{}{}
				}
			}
			entry.clonedRootIDs[rootIndex] = destRootID
			next.destRefCount[destRootID]++
		}
	}

	if old != nil && reclaim != nil {
		unused := make([]uint64, 0, len(old.destRefCount))
		for destRootID, refs := range old.destRefCount {
			if refs > 0 && next.destRefCount[destRootID] == 0 {
				unused = append(unused, destRootID)
			}
		}
		sort.Slice(unused, func(i, j int) bool { return unused[i] < unused[j] })
		for _, destRootID := range unused {
			if err := reclaim(destRootID, old.destPages[destRootID]); err != nil {
				return nil, 0, err
			}
		}
	}
	return next, dirty, nil
}

// collectionEntryKeyString is safe because a basis owns and pins its immutable
// key buffers for at least as long as byKey can reference them.
func collectionEntryKeyString(key []byte) string {
	return unsafe.String(unsafe.SliceData(key), len(key))
}

func collectionEntriesSorted(entries []collectionEntry) bool {
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].key, entries[i].key) > 0 {
			return false
		}
	}
	return true
}

func collectionBasisDirtyDescriptorCount(old, next *collectionBasis) int {
	if old == nil {
		return len(next.entries)
	}
	sameSourceGeneration := old.token.indexGenerationID == next.token.indexGenerationID
	dirty := 0
	for i := range next.entries {
		oldIndex, ok := old.byKey[collectionEntryKeyString(next.entries[i].key)]
		if !ok || oldIndex < 0 || oldIndex >= len(old.entries) || !equalRootIDVectors(old.entries[oldIndex].sourceRootIDs, next.entries[i].sourceRootIDs) || (!sameSourceGeneration && len(next.entries[i].sourceRootIDs) > 0) {
			dirty++
		}
	}
	for i := range old.entries {
		if _, ok := next.byKey[collectionEntryKeyString(old.entries[i].key)]; !ok {
			dirty++
		}
	}
	return dirty
}

func equalRootIDVectors(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (basis *collectionBasis) replacements() ([]vacuumCollectionRootReplacement, error) {
	if basis == nil {
		return nil, errors.New("vacuum: missing collection basis")
	}
	replacements := make([]vacuumCollectionRootReplacement, 0, len(basis.entries))
	for _, entry := range basis.entries {
		if len(entry.sourceRootIDs) != len(entry.clonedRootIDs) {
			return nil, fmt.Errorf("vacuum: descriptor %q has mismatched source/clone vectors", entry.key)
		}
		if equalRootIDVectors(entry.sourceRootIDs, entry.clonedRootIDs) {
			continue
		}
		replacements = append(replacements, vacuumCollectionRootReplacement{
			key:   append([]byte(nil), entry.key...),
			value: encodeCollectionRootDescriptorRootIDs(entry.clonedRootIDs),
		})
	}
	return replacements, nil
}

type vacuumSharedCollectionRootKey struct {
	sourcePager  *pager.Pager
	sourceRootID uint64
}

type vacuumSharedCollectionRootEntry struct {
	key        vacuumSharedCollectionRootKey
	destRootID uint64
	pages      []uint64
	refCount   int
}

type vacuumSharedPageNode struct {
	sourceKey    vacuumSharedCollectionRootKey
	hasSourceKey bool
	destPageID   uint64
	children     []uint64
	refCount     int
}

var (
	errVacuumSubtreeNotAllLeafRefs = errors.New("vacuum: subtree is not all-leafref internal pages")
	errVacuumDiffBudgetExceeded    = errors.New("vacuum: outer-leaf diff budget exceeded")
)

const (
	vacuumStreamedPatchMaxDiffPages = 16384
	vacuumStreamedPatchMinDiffPages = 64
	vacuumStreamedPatchMaxDeltaOps  = 16384
	vacuumStreamedPatchMaxStack     = 65536
)

type vacuumStreamedCollectionKey struct {
	sourcePager   *pager.Pager
	descriptorKey string
	rootIndex     int
}

type vacuumStreamedCollectionAnchor struct {
	sourcePager      *pager.Pager
	sourceRootID     uint64
	destRootID       uint64
	destNode         *vacuumSharedPageNode
	destPager        *pager.Pager
	baseDelta        bool
	prefixComp       bool
	compactChildRefs bool
	destPageCount    uint64
}

type vacuumLeafRefDeltaOp struct {
	key      []byte
	childRef page.ChildRef
	delete   bool
}

type vacuumCoalescedRunKey struct {
	sourcePager *pager.Pager
	wantOpts    node.BuilderOptions
	leafLogRefs bool
	numPages    int
	hash        uint64
}

type vacuumCoalescedRunEntry struct {
	sourcePageIDs []uint64
	boundaryKeys  [][]byte
	out           []internalRewriteEntry
	destNodes     []*vacuumSharedPageNode
}

// vacuumSharedCollectionRoots deduplicates cloned collection root subtrees in
// newPager across the current collectionBasis, olderReplacement, deferred
// cutovers, and primary proof roots within a single VacuumIndexOnline run.
//
// For non-DAG roots (such as pure-pager bulk-repacked roots), entries are keyed
// at the root level in bySource/byDest. For outer-leaf-log (all-leafref)
// internal-page trees, individual internal pages are shared in a refcounted
// DAG (dagBySource/dagByDest) keyed by immutable (sourcePager, sourcePageID):
// every parent node holds 1 ref on each child destPageID, and every live root
// (collectionBasis or olderReplacement) holds 1 ref on its root destPageID.
// Coalesced contiguous runs of sparse/upgrading internal pages are also shared
// across durable slots via coalescedRuns (weakly referencing live dagByDest
// nodes). Destination pages are allocated directly from baseAlloc (never
// through a caller's per-root recordingAllocator) and are freed back to
// baseAlloc (or deferred via sharedBase.release when primary rebuild is active)
// only when refCount drops to zero.
type vacuumSharedCollectionRoots struct {
	baseAlloc       vacuumCollectionAllocator
	sharedBase      *vacuumSharedBase
	buildOpts       bulk.BuildOptions
	bySource        map[vacuumSharedCollectionRootKey]*vacuumSharedCollectionRootEntry
	byDest          map[uint64]*vacuumSharedCollectionRootEntry
	dagBySource     map[vacuumSharedCollectionRootKey]*vacuumSharedPageNode
	olderBySource   map[vacuumSharedCollectionRootKey]*vacuumSharedPageNode
	dagByDest       map[uint64]*vacuumSharedPageNode
	coalescedRuns   map[vacuumCoalescedRunKey][]*vacuumCoalescedRunEntry
	streamedAnchors map[vacuumStreamedCollectionKey]*vacuumStreamedCollectionAnchor
}

func newVacuumSharedCollectionRoots(baseAlloc vacuumCollectionAllocator, sharedBase *vacuumSharedBase, buildOpts bulk.BuildOptions) *vacuumSharedCollectionRoots {
	if baseAlloc == nil {
		return nil
	}
	return &vacuumSharedCollectionRoots{
		baseAlloc:       baseAlloc,
		sharedBase:      sharedBase,
		buildOpts:       buildOpts,
		bySource:        make(map[vacuumSharedCollectionRootKey]*vacuumSharedCollectionRootEntry),
		byDest:          make(map[uint64]*vacuumSharedCollectionRootEntry),
		dagBySource:     make(map[vacuumSharedCollectionRootKey]*vacuumSharedPageNode),
		olderBySource:   make(map[vacuumSharedCollectionRootKey]*vacuumSharedPageNode),
		dagByDest:       make(map[uint64]*vacuumSharedPageNode),
		coalescedRuns:   make(map[vacuumCoalescedRunKey][]*vacuumCoalescedRunEntry),
		streamedAnchors: make(map[vacuumStreamedCollectionKey]*vacuumStreamedCollectionAnchor),
	}
}

func (s *vacuumSharedCollectionRoots) lookupDAGDest(sourcePager *pager.Pager, sourcePageID uint64) (uint64, bool) {
	if s == nil || sourcePager == nil || sourcePageID == 0 || primaryarena.IsPage(sourcePageID) {
		return 0, false
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourcePageID}
	if n := s.dagBySource[key]; n != nil && n.refCount > 0 {
		return n.destPageID, true
	}
	if n := s.olderBySource[key]; n != nil && n.refCount > 0 && s.dagByDest[n.destPageID] == n {
		return n.destPageID, true
	}
	return 0, false
}

func (s *vacuumSharedCollectionRoots) lookupDest(sourcePager *pager.Pager, sourcePageID uint64) (uint64, bool) {
	if s == nil || sourcePager == nil || sourcePageID == 0 || primaryarena.IsPage(sourcePageID) {
		return 0, false
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourcePageID}
	if entry := s.bySource[key]; entry != nil && entry.refCount > 0 {
		return entry.destRootID, true
	}
	if n := s.dagBySource[key]; n != nil && n.refCount > 0 {
		return n.destPageID, true
	}
	if n := s.olderBySource[key]; n != nil && n.refCount > 0 && s.dagByDest[n.destPageID] == n {
		return n.destPageID, true
	}
	return 0, false
}

func (s *vacuumSharedCollectionRoots) has(sourcePager *pager.Pager, sourceRootID uint64) bool {
	_, ok := s.lookupDest(sourcePager, sourceRootID)
	return ok
}

func (s *vacuumSharedCollectionRoots) containsDest(destRootID uint64) bool {
	if s == nil || destRootID == 0 {
		return false
	}
	if entry := s.byDest[destRootID]; entry != nil && entry.refCount > 0 {
		return true
	}
	if n := s.dagByDest[destRootID]; n != nil && n.refCount > 0 {
		return true
	}
	return false
}

func (s *vacuumSharedCollectionRoots) isDAGDest(destPageID uint64) bool {
	if s == nil || destPageID == 0 {
		return false
	}
	n := s.dagByDest[destPageID]
	return n != nil && n.refCount > 0
}

func (s *vacuumSharedCollectionRoots) refCount(destRootID uint64) int {
	if s == nil || destRootID == 0 {
		return 0
	}
	if entry := s.byDest[destRootID]; entry != nil {
		return entry.refCount
	}
	if n := s.dagByDest[destRootID]; n != nil {
		return n.refCount
	}
	return 0
}

func (s *vacuumSharedCollectionRoots) acquire(
	sourcePager *pager.Pager,
	sourceRootID uint64,
	buildOpts bulk.BuildOptions,
	cloneFn func(alloc vacuumCollectionAllocator) (uint64, error),
) (destRootID uint64, pages []uint64, newlyAllocated uint64, shared bool, err error) {
	if s == nil || sourcePager == nil || sourceRootID == 0 || primaryarena.IsPage(sourceRootID) || buildOpts != s.buildOpts {
		return 0, nil, 0, false, nil
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourceRootID}
	if entry, ok := s.bySource[key]; ok && entry != nil && entry.refCount > 0 {
		entry.refCount++
		return entry.destRootID, entry.pages, 0, true, nil
	}
	recordingAlloc := newVacuumRecordingAllocator(s.baseAlloc)
	destID, cloneErr := cloneFn(recordingAlloc)
	if cloneErr != nil {
		return 0, nil, 0, true, errors.Join(cloneErr, s.freePages(recordingAlloc.pages))
	}
	if destID == 0 {
		return 0, nil, 0, true, errors.Join(fmt.Errorf("vacuum: clone of collection root %d returned zero", sourceRootID), s.freePages(recordingAlloc.pages))
	}
	ownedPages := append([]uint64(nil), recordingAlloc.pages...)
	entry := &vacuumSharedCollectionRootEntry{
		key:        key,
		destRootID: destID,
		pages:      ownedPages,
		refCount:   1,
	}
	s.bySource[key] = entry
	s.byDest[destID] = entry
	return destID, ownedPages, uint64(len(ownedPages)), true, nil
}

type vacuumSubtreeCloneCtx struct {
	shared          *vacuumSharedCollectionRoots
	sourcePager     *pager.Pager
	newPager        *pager.Pager
	visitSourcePage func(uint64)
	inProgress      map[uint64]struct{}
	newlyAllocated  uint64
}

type vacuumWrittenInternalPage struct {
	pid      uint64
	children []uint64
}

func extractInternalChildPageIDs(pageData []byte) ([]uint64, error) {
	n := node.NewNodeView(pageData)
	count := n.Count()
	var children []uint64
	for i := uint16(0); i < count; i++ {
		_, childRef, err := n.GetInternalEntryRefView(i)
		if err != nil {
			return nil, err
		}
		if childRef.Kind == page.ChildRefPage {
			children = append(children, childRef.Page)
		}
	}
	return children, nil
}

// acquireSubtree clones an all-leafref (IndexOuterLeavesInValueLog) internal
// B+Tree into newPager while reusing any unchanged internal subtrees already
// present in s.dagBySource for the same sourcePager. If sourceRootID is not an
// all-leafref internal tree (for example, a pure-pager or mixed tree), it rolls
// back any temporary allocations and returns handled=false, err=nil so the
// caller can fall back cleanly.
func (s *vacuumSharedCollectionRoots) acquireSubtree(
	sourcePager *pager.Pager,
	sourceRootID uint64,
	newPager *pager.Pager,
	buildOpts bulk.BuildOptions,
	visitSourcePage func(uint64),
) (destRootID uint64, newlyAllocated uint64, handled bool, err error) {
	if s == nil || sourcePager == nil || newPager == nil || sourceRootID == 0 || primaryarena.IsPage(sourceRootID) || buildOpts != s.buildOpts {
		return 0, 0, false, nil
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourceRootID}
	if existing := s.dagBySource[key]; existing != nil && existing.refCount > 0 {
		existing.refCount++
		return existing.destPageID, 0, true, nil
	}
	if entry := s.bySource[key]; entry != nil && entry.refCount > 0 {
		// Already cached as a non-DAG root (e.g. pure-pager bulk repack).
		return 0, 0, false, nil
	}

	c := &vacuumSubtreeCloneCtx{
		shared:          s,
		sourcePager:     sourcePager,
		newPager:        newPager,
		visitSourcePage: visitSourcePage,
		inProgress:      make(map[uint64]struct{}, 8),
	}
	pages, hasLeafRef, rootOpts, cloneErr := c.cloneSubtreeSplit(sourceRootID, true)
	if cloneErr != nil {
		if errors.Is(cloneErr, errVacuumSubtreeNotAllLeafRefs) {
			return 0, 0, false, nil
		}
		return 0, 0, true, cloneErr
	}
	if !hasLeafRef || len(pages) == 0 {
		var ids []uint64
		for _, p := range pages {
			ids = append(ids, p.ref.Page)
		}
		return 0, 0, false, s.releaseRoots(ids)
	}
	if len(pages) == 1 {
		return pages[0].ref.Page, c.newlyAllocated, true, nil
	}

	var allocIDs []uint64
	var written []vacuumWrittenInternalPage
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := s.baseAlloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		allocIDs = append(allocIDs, pid)
		return pid, make([]byte, page.PageSize), nil
	}
	writePage := func(pid uint64, data []byte) error {
		children, err := extractInternalChildPageIDs(data)
		if err != nil {
			return err
		}
		if err := newPager.Write(pid, data); err != nil {
			return err
		}
		written = append(written, vacuumWrittenInternalPage{pid: pid, children: children})
		return nil
	}
	resetAttempt := func() error {
		err := s.freePages(allocIDs)
		allocIDs = nil
		written = nil
		return err
	}
	newRoot, wrapErr := wrapSplitInternalLevelWithRetry(buildSplitInternalLevel, pages, rootOpts, sourceRootID, allocPage, writePage, resetAttempt)
	if wrapErr != nil {
		var childIDs []uint64
		for _, p := range pages {
			childIDs = append(childIDs, p.ref.Page)
		}
		return 0, 0, true, errors.Join(wrapErr, resetAttempt(), s.releaseRoots(childIDs))
	}
	for _, wp := range written {
		s.dagByDest[wp.pid] = &vacuumSharedPageNode{
			destPageID: wp.pid,
			children:   wp.children,
			refCount:   1,
		}
	}
	c.newlyAllocated += uint64(len(written))
	return newRoot, c.newlyAllocated, true, nil
}

const (
	vacuumHeight1CoalesceFillNumerator   = 3
	vacuumHeight1CoalesceFillDenominator = 5 // 60% of page.PageSize

	vacuumHeight1RunMinLen    = 4
	vacuumHeight1RunMaxLen    = 8
	vacuumHeight1RunCutMask   = uint64(3) // ~1/4 boundary probability -> avg ~6 pages
	vacuumHeightGe2RunMinLen  = 8
	vacuumHeightGe2RunMaxLen  = 32
	vacuumHeightGe2RunCutMask = uint64(15) // ~1/16 boundary probability -> avg ~17 pages
)

func vacuumMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func vacuumCoalesceShouldCutRun(runLen int, candPageID uint64, leafLogRefs bool) bool {
	if leafLogRefs {
		if runLen >= vacuumHeight1RunMaxLen {
			return true
		}
		return runLen >= vacuumHeight1RunMinLen && (vacuumMix64(candPageID)&vacuumHeight1RunCutMask) == 0
	}
	if runLen >= vacuumHeightGe2RunMaxLen {
		return true
	}
	return runLen >= vacuumHeightGe2RunMinLen && (vacuumMix64(candPageID)&vacuumHeightGe2RunCutMask) == 0
}

func vacuumTargetInternalBuilderOptions(n *node.Node, buildOpts bulk.BuildOptions) node.BuilderOptions {
	wantPrefix := n.InternalPrefixCompressedEnabled() || buildOpts.InternalPrefixCompression
	wantCompact := (n.InternalCompactChildRefsEnabled() || buildOpts.InternalCompactChildRefs) && wantPrefix
	return node.BuilderOptions{
		InternalBaseDelta:         n.InternalBaseDeltaEnabled() && !wantPrefix,
		InternalPrefixCompression: wantPrefix,
		InternalCompactChildRefs:  wantCompact,
	}
}

type vacuumCoalesceCandidate struct {
	parentKey   []byte
	pageID      uint64
	node        *node.Node
	wantOpts    node.BuilderOptions
	leafLogRefs bool
	upgrading   bool
	sparse      bool
}

func vacuumCoalesceRunKey(sourcePager *pager.Pager, run []vacuumCoalesceCandidate) vacuumCoalescedRunKey {
	h := uint64(14695981039346656037)
	const prime = uint64(1099511628211)
	for i, cand := range run {
		h ^= vacuumMix64(cand.pageID)
		h *= prime
		if i > 0 {
			h ^= uint64(len(cand.parentKey))
			h *= prime
			for _, b := range cand.parentKey {
				h ^= uint64(b)
				h *= prime
			}
		}
	}
	return vacuumCoalescedRunKey{
		sourcePager: sourcePager,
		wantOpts:    run[0].wantOpts,
		leafLogRefs: run[0].leafLogRefs,
		numPages:    len(run),
		hash:        h,
	}
}

func (e *vacuumCoalescedRunEntry) matches(run []vacuumCoalesceCandidate) bool {
	if e == nil || len(e.sourcePageIDs) != len(run) || len(e.boundaryKeys) != len(run)-1 {
		return false
	}
	for i, cand := range run {
		if e.sourcePageIDs[i] != cand.pageID {
			return false
		}
		if i > 0 && !bytes.Equal(e.boundaryKeys[i-1], cand.parentKey) {
			return false
		}
	}
	return true
}

func (s *vacuumSharedCollectionRoots) lookupCoalescedRun(sourcePager *pager.Pager, run []vacuumCoalesceCandidate) ([]internalRewriteEntry, bool) {
	entry, ok := s.findLiveCoalescedRunEntry(sourcePager, run)
	if !ok {
		return nil, false
	}
	for _, dn := range entry.destNodes {
		dn.refCount++
	}
	out := make([]internalRewriteEntry, len(entry.out))
	copy(out, entry.out)
	out[0].key = run[0].parentKey
	return out, true
}

func (s *vacuumSharedCollectionRoots) peekCoalescedRunDestIDs(sourcePager *pager.Pager, run []vacuumCoalesceCandidate) ([]uint64, bool) {
	entry, ok := s.findLiveCoalescedRunEntry(sourcePager, run)
	if !ok {
		return nil, false
	}
	ids := make([]uint64, len(entry.destNodes))
	for i, dn := range entry.destNodes {
		ids[i] = dn.destPageID
	}
	return ids, true
}

func (s *vacuumSharedCollectionRoots) findLiveCoalescedRunEntry(sourcePager *pager.Pager, run []vacuumCoalesceCandidate) (*vacuumCoalescedRunEntry, bool) {
	if s == nil || sourcePager == nil || len(run) < 2 || len(s.coalescedRuns) == 0 {
		return nil, false
	}
	key := vacuumCoalesceRunKey(sourcePager, run)
	bucket := s.coalescedRuns[key]
	if len(bucket) == 0 {
		return nil, false
	}
	pruned := false
	for idx := 0; idx < len(bucket); idx++ {
		entry := bucket[idx]
		if !entry.matches(run) {
			continue
		}
		allLive := len(entry.destNodes) == len(entry.out) && len(entry.destNodes) > 0
		if allLive {
			for _, dn := range entry.destNodes {
				if dn == nil || dn.refCount <= 0 || s.dagByDest[dn.destPageID] != dn {
					allLive = false
					break
				}
			}
		}
		if !allLive {
			bucket[idx] = bucket[len(bucket)-1]
			bucket[len(bucket)-1] = nil
			bucket = bucket[:len(bucket)-1]
			idx--
			pruned = true
			continue
		}
		if pruned {
			if len(bucket) == 0 {
				delete(s.coalescedRuns, key)
			} else {
				s.coalescedRuns[key] = bucket
			}
		}
		return entry, true
	}
	if pruned {
		if len(bucket) == 0 {
			delete(s.coalescedRuns, key)
		} else {
			s.coalescedRuns[key] = bucket
		}
	}
	return nil, false
}

func (s *vacuumSharedCollectionRoots) storeCoalescedRun(sourcePager *pager.Pager, run []vacuumCoalesceCandidate, out []internalRewriteEntry, destNodes []*vacuumSharedPageNode) {
	if s == nil || sourcePager == nil || len(run) < 2 || len(out) == 0 || len(out) != len(destNodes) {
		return
	}
	key := vacuumCoalesceRunKey(sourcePager, run)
	sourcePageIDs := make([]uint64, len(run))
	boundaryKeys := make([][]byte, len(run)-1)
	for i, cand := range run {
		sourcePageIDs[i] = cand.pageID
		if i > 0 {
			boundaryKeys[i-1] = append([]byte(nil), cand.parentKey...)
		}
	}
	outCopy := make([]internalRewriteEntry, len(out))
	for i, e := range out {
		var k []byte
		if i > 0 {
			k = append([]byte(nil), e.key...)
		}
		outCopy[i] = internalRewriteEntry{key: k, ref: e.ref}
	}
	nodesCopy := append([]*vacuumSharedPageNode(nil), destNodes...)
	s.coalescedRuns[key] = append(s.coalescedRuns[key], &vacuumCoalescedRunEntry{
		sourcePageIDs: sourcePageIDs,
		boundaryKeys:  boundaryKeys,
		out:           outCopy,
		destNodes:     nodesCopy,
	})
}

func (s *vacuumSharedCollectionRoots) inspectCoalesceCandidateForEstimate(sourcePager *pager.Pager, childID uint64, parentKey []byte) (vacuumCoalesceCandidate, bool, error) {
	childKey := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: childID}
	if existing := s.dagBySource[childKey]; existing != nil && existing.refCount > 0 {
		return vacuumCoalesceCandidate{}, false, nil
	}
	data, err := sourcePager.Get(childID)
	if err != nil {
		return vacuumCoalesceCandidate{}, false, err
	}
	cn := node.NewNode(data)
	if cn.Type() != page.PageTypeInternal || cn.Count() == 0 {
		return vacuumCoalesceCandidate{}, false, nil
	}
	wantOpts := vacuumTargetInternalBuilderOptions(cn, s.buildOpts)
	upgrading := wantOpts.InternalPrefixCompression != cn.InternalPrefixCompressedEnabled() ||
		wantOpts.InternalCompactChildRefs != cn.InternalCompactChildRefsEnabled()
	freeSpace := cn.FreeSpace()
	if freeSpace < 0 {
		freeSpace = 0
	}
	usedBytes := page.PageSize - freeSpace
	sparse := usedBytes*vacuumHeight1CoalesceFillDenominator < page.PageSize*vacuumHeight1CoalesceFillNumerator
	if !sparse && !upgrading {
		return vacuumCoalesceCandidate{}, false, nil
	}
	return vacuumCoalesceCandidate{
		parentKey:   parentKey,
		pageID:      childID,
		node:        cn,
		wantOpts:    wantOpts,
		leafLogRefs: cn.InternalLeafLogRefsEnabled(),
		upgrading:   upgrading,
		sparse:      sparse,
	}, true, nil
}

func (c *vacuumSubtreeCloneCtx) inspectCoalesceCandidate(childID uint64, parentKey []byte) (vacuumCoalesceCandidate, bool, error) {
	if _, active := c.inProgress[childID]; active {
		return vacuumCoalesceCandidate{}, false, nil
	}
	return c.shared.inspectCoalesceCandidateForEstimate(c.sourcePager, childID, parentKey)
}

func vacuumCoalesceCandidatesOrdered(prev vacuumCoalesceCandidate, prevIsFirstInRun bool, next vacuumCoalesceCandidate) (bool, error) {
	if prev.node == nil || next.node == nil || prev.node.Count() == 0 || next.node.Count() == 0 {
		return false, nil
	}
	var prevLastKey []byte
	if !prevIsFirstInRun && prev.node.Count() == 1 {
		prevLastKey = prev.parentKey
	} else {
		var err error
		prevLastKey, _, err = prev.node.GetInternalEntryRefView(prev.node.Count() - 1)
		if err != nil {
			return false, err
		}
	}
	if bytes.Compare(prevLastKey, next.parentKey) >= 0 {
		return false, nil
	}
	if next.node.Count() > 1 {
		nextSecondKey, _, err := next.node.GetInternalEntryRefView(1)
		if err != nil {
			return false, err
		}
		if bytes.Compare(next.parentKey, nextSecondKey) >= 0 {
			return false, nil
		}
	}
	return true, nil
}

func (c *vacuumSubtreeCloneCtx) coalesceHeight1Run(run []vacuumCoalesceCandidate) ([]internalRewriteEntry, bool, error) {
	opts := run[0].wantOpts
	// With run-level DAG sharing (coalescedRuns), any strictly smaller page
	// count saves space across both durable slots.
	maxAcceptedPages := len(run) - 1

	type packedHeight1Page struct {
		hint   uint64
		buf    []byte
		firstK []byte
	}
	var (
		packed []packedHeight1Page
		curBuf []byte
		curHnt uint64
		b      *node.Builder
		firstK []byte
	)
	releaseBuilder := func() {
		if b != nil {
			b.ReleaseScratch()
			b = nil
		}
	}
	startPage := func(hint uint64) {
		curBuf = make([]byte, page.PageSize)
		curHnt = hint
		b = node.NewBuilderWithOptions(curBuf, page.PageTypeInternal, opts)
		firstK = nil
	}
	finishPage := func() {
		b.FinishNoNode()
		b = nil
		entryKey := firstK
		if len(packed) == 0 {
			entryKey = run[0].parentKey
		}
		packed = append(packed, packedHeight1Page{
			hint:   curHnt,
			buf:    curBuf,
			firstK: entryKey,
		})
	}

	// Pack in memory first without touching baseAlloc or newPager so rejected
	// runs allocate zero speculative pager pages and never inflate high-water
	// marks when sharedBase defers reclamation.
	startPage(run[0].pageID)
	for idx, cand := range run {
		cnt := cand.node.Count()
		for j := uint16(0); j < cnt; j++ {
			keyView, childRef, err := cand.node.GetInternalEntryRefView(j)
			if err != nil {
				releaseBuilder()
				return nil, false, err
			}
			if childRef.Kind != page.ChildRefLeafLog {
				releaseBuilder()
				return nil, false, fmt.Errorf("vacuum: unexpected child ref kind %d in height-1 page %d", childRef.Kind, cand.pageID)
			}
			entryKey := keyView
			if idx > 0 && j == 0 {
				entryKey = cand.parentKey
			}
			if b.Count() == 0 && len(packed) > 0 {
				firstK = append([]byte(nil), entryKey...)
			}
			err = b.AddInternalChildRef(entryKey, childRef)
			if errors.Is(err, node.ErrNodeFull) {
				if b.Count() == 0 {
					// Entry does not fit an empty target-encoded page; fall back
					// to per-page source-keyed cloning (which can preserve legacy
					// encoding if needed).
					releaseBuilder()
					return nil, false, nil
				}
				finishPage()
				if len(packed) >= maxAcceptedPages {
					// Repacking this run cannot save any pages; fall back to
					// dagBySource cloning with zero allocations.
					return nil, false, nil
				}
				startPage(cand.pageID)
				firstK = append([]byte(nil), entryKey...)
				if err := b.AddInternalChildRef(entryKey, childRef); err != nil {
					releaseBuilder()
					if errors.Is(err, node.ErrNodeFull) {
						return nil, false, nil
					}
					return nil, false, err
				}
				continue
			}
			if err != nil {
				releaseBuilder()
				return nil, false, err
			}
		}
	}
	if b.Count() > 0 {
		if len(packed)+1 > maxAcceptedPages {
			releaseBuilder()
			return nil, false, nil
		}
		finishPage()
	} else {
		releaseBuilder()
	}

	// Run met the savings threshold: allocate destination page IDs, stamp page
	// headers + checksums, and write to newPager.
	allocIDs := make([]uint64, 0, len(packed))
	out := make([]internalRewriteEntry, 0, len(packed))
	for _, pp := range packed {
		pid, err := c.shared.baseAlloc.Alloc(pp.hint)
		if err != nil {
			return nil, false, errors.Join(err, c.shared.freePages(allocIDs))
		}
		allocIDs = append(allocIDs, pid)
		pn := node.NewNode(pp.buf)
		pn.SetPageID(pid)
		pn.UpdateChecksum()
		if err := c.newPager.Write(pid, pp.buf); err != nil {
			return nil, false, errors.Join(err, c.shared.freePages(allocIDs))
		}
		out = append(out, internalRewriteEntry{
			key: pp.firstK,
			ref: page.PageChildRef(pid),
		})
	}

	if c.visitSourcePage != nil {
		for _, cand := range run {
			c.visitSourcePage(cand.pageID)
		}
	}
	destNodes := make([]*vacuumSharedPageNode, len(out))
	for i, e := range out {
		dn := &vacuumSharedPageNode{
			destPageID: e.ref.Page,
			children:   nil,
			refCount:   1,
		}
		c.shared.dagByDest[e.ref.Page] = dn
		destNodes[i] = dn
	}
	c.shared.storeCoalescedRun(c.sourcePager, run, out, destNodes)
	c.newlyAllocated += uint64(len(out))
	return out, true, nil
}

func (c *vacuumSubtreeCloneCtx) coalesceHeightGe2Run(run []vacuumCoalesceCandidate) ([]internalRewriteEntry, error) {
	type acquiredCand struct {
		cand     vacuumCoalesceCandidate
		entries  []internalRewriteEntry
		acquired []uint64
	}
	perCand := make([]acquiredCand, 0, len(run))
	inProgressMarked := make([]uint64, 0, len(run))
	defer func() {
		for _, pid := range inProgressMarked {
			delete(c.inProgress, pid)
		}
	}()
	releasePerCand := func(fromIdx int) error {
		var errs []error
		for i := fromIdx; i < len(perCand); i++ {
			if err := c.shared.releaseRoots(perCand[i].acquired); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}

	totalEntries := 0
	for _, cand := range run {
		if _, active := c.inProgress[cand.pageID]; active {
			return nil, errors.Join(fmt.Errorf("vacuum: cycle detected at page %d", cand.pageID), releasePerCand(0))
		}
		c.inProgress[cand.pageID] = struct{}{}
		inProgressMarked = append(inProgressMarked, cand.pageID)

		candEntries, candAcquired, candHasLeafRef, err := c.acquireInternalChildren(cand.pageID, cand.node)
		if err != nil {
			rollbackErr := releasePerCand(0)
			if rollbackErr != nil {
				if errors.Is(err, errVacuumSubtreeNotAllLeafRefs) {
					return nil, rollbackErr
				}
				return nil, errors.Join(err, rollbackErr)
			}
			return nil, err
		}
		if !candHasLeafRef || len(candEntries) == 0 {
			if rollbackErr := errors.Join(c.shared.releaseRoots(candAcquired), releasePerCand(0)); rollbackErr != nil {
				return nil, rollbackErr
			}
			return nil, errVacuumSubtreeNotAllLeafRefs
		}
		perCand = append(perCand, acquiredCand{
			cand:     cand,
			entries:  candEntries,
			acquired: candAcquired,
		})
		totalEntries += len(candEntries)
	}

	fallbackIndividual := func() ([]internalRewriteEntry, error) {
		out := make([]internalRewriteEntry, 0, len(perCand))
		var finishedDest []uint64
		for i, pc := range perCand {
			subPages, _, _, err := c.finishInternalNode(pc.cand.pageID, pc.cand.node, pc.entries, pc.acquired)
			if err != nil {
				// finishInternalNode already released pc.acquired on error.
				return nil, errors.Join(err, c.shared.releaseRoots(finishedDest), releasePerCand(i+1))
			}
			for j, sp := range subPages {
				entryKey := pc.cand.parentKey
				if j > 0 {
					entryKey = sp.key
				}
				out = append(out, internalRewriteEntry{key: entryKey, ref: sp.ref})
				finishedDest = append(finishedDest, sp.ref.Page)
			}
		}
		return out, nil
	}

	// Verify all flattened entries are PageChildRef and strictly ordered before
	// packing in memory.
	opts := run[0].wantOpts
	maxAcceptedPages := len(run) - 1
	type packedHeightGe2Page struct {
		hint     uint64
		buf      []byte
		firstK   []byte
		children []uint64
	}
	var (
		packed      []packedHeightGe2Page
		curBuf      []byte
		curHnt      uint64
		b           *node.Builder
		firstK      []byte
		curChildren []uint64
		prevKey     []byte
		hasPrevKey  bool
	)
	releaseBuilder := func() {
		if b != nil {
			b.ReleaseScratch()
			b = nil
		}
	}
	startPage := func(hint uint64) {
		curBuf = make([]byte, page.PageSize)
		curHnt = hint
		b = node.NewBuilderWithOptions(curBuf, page.PageTypeInternal, opts)
		firstK = nil
		curChildren = nil
	}
	finishPage := func() {
		b.FinishNoNode()
		b = nil
		entryKey := firstK
		if len(packed) == 0 {
			entryKey = run[0].parentKey
		}
		packed = append(packed, packedHeightGe2Page{
			hint:     curHnt,
			buf:      curBuf,
			firstK:   entryKey,
			children: curChildren,
		})
	}

	// Pack in memory first without touching baseAlloc or newPager so rejected
	// runs allocate zero speculative pager pages.
	canCoalesce := totalEntries > 0
	startPage(run[0].pageID)
packLoop:
	for idx, pc := range perCand {
		for j, e := range pc.entries {
			if e.ref.Kind != page.ChildRefPage {
				canCoalesce = false
				break packLoop
			}
			entryKey := e.key
			if idx > 0 && j == 0 {
				entryKey = pc.cand.parentKey
			}
			if hasPrevKey && bytes.Compare(prevKey, entryKey) >= 0 {
				canCoalesce = false
				break packLoop
			}
			prevKey = entryKey
			hasPrevKey = true

			if b.Count() == 0 && len(packed) > 0 {
				firstK = append([]byte(nil), entryKey...)
			}
			err := b.AddInternalChildRef(entryKey, e.ref)
			if errors.Is(err, node.ErrNodeFull) {
				if b.Count() == 0 {
					canCoalesce = false
					break packLoop
				}
				finishPage()
				if len(packed) >= maxAcceptedPages {
					canCoalesce = false
					break packLoop
				}
				startPage(pc.cand.pageID)
				firstK = append([]byte(nil), entryKey...)
				if err := b.AddInternalChildRef(entryKey, e.ref); err != nil {
					if errors.Is(err, node.ErrNodeFull) {
						canCoalesce = false
						break packLoop
					}
					releaseBuilder()
					return nil, errors.Join(err, releasePerCand(0))
				}
				curChildren = append(curChildren, e.ref.Page)
				continue
			}
			if err != nil {
				releaseBuilder()
				return nil, errors.Join(err, releasePerCand(0))
			}
			curChildren = append(curChildren, e.ref.Page)
		}
	}
	if !canCoalesce {
		releaseBuilder()
		return fallbackIndividual()
	}
	if b.Count() > 0 {
		if len(packed)+1 > maxAcceptedPages {
			releaseBuilder()
			return fallbackIndividual()
		}
		finishPage()
	} else {
		releaseBuilder()
	}
	if len(packed) == 0 || len(packed) > maxAcceptedPages {
		return fallbackIndividual()
	}

	// Run met the savings threshold: allocate destination page IDs, stamp page
	// headers + checksums, and write to newPager.
	allocIDs := make([]uint64, 0, len(packed))
	out := make([]internalRewriteEntry, 0, len(packed))
	for _, pp := range packed {
		pid, err := c.shared.baseAlloc.Alloc(pp.hint)
		if err != nil {
			return nil, errors.Join(err, c.shared.freePages(allocIDs), releasePerCand(0))
		}
		allocIDs = append(allocIDs, pid)
		pn := node.NewNode(pp.buf)
		pn.SetPageID(pid)
		pn.UpdateChecksum()
		if err := c.newPager.Write(pid, pp.buf); err != nil {
			return nil, errors.Join(err, c.shared.freePages(allocIDs), releasePerCand(0))
		}
		out = append(out, internalRewriteEntry{
			key: pp.firstK,
			ref: page.PageChildRef(pid),
		})
	}

	if c.visitSourcePage != nil {
		for _, cand := range run {
			c.visitSourcePage(cand.pageID)
		}
	}
	destNodes := make([]*vacuumSharedPageNode, len(out))
	for i, e := range out {
		dn := &vacuumSharedPageNode{
			destPageID: e.ref.Page,
			children:   packed[i].children,
			refCount:   1,
		}
		c.shared.dagByDest[e.ref.Page] = dn
		destNodes[i] = dn
	}
	c.shared.storeCoalescedRun(c.sourcePager, run, out, destNodes)
	c.newlyAllocated += uint64(len(out))
	return out, nil
}

func (c *vacuumSubtreeCloneCtx) acquireInternalChildren(oldID uint64, n *node.Node) ([]internalRewriteEntry, []uint64, bool, error) {
	count := n.Count()
	entries := make([]internalRewriteEntry, 0, int(count))
	var acquiredChildren []uint64
	hasLeafRef := false
	rollback := func() error {
		return c.shared.releaseRoots(acquiredChildren)
	}
	var pendingRun []vacuumCoalesceCandidate
	flushPendingRun := func() error {
		if len(pendingRun) == 0 {
			return nil
		}
		run := pendingRun
		pendingRun = nil
		if len(run) >= 2 {
			if cachedPages, hit := c.shared.lookupCoalescedRun(c.sourcePager, run); hit {
				hasLeafRef = true
				for _, pp := range cachedPages {
					entries = append(entries, pp)
					acquiredChildren = append(acquiredChildren, pp.ref.Page)
				}
				return nil
			}
			if run[0].leafLogRefs {
				packedPages, accepted, err := c.coalesceHeight1Run(run)
				if err != nil {
					return err
				}
				if accepted {
					hasLeafRef = true
					for _, pp := range packedPages {
						entries = append(entries, pp)
						acquiredChildren = append(acquiredChildren, pp.ref.Page)
					}
					return nil
				}
			} else {
				outPages, err := c.coalesceHeightGe2Run(run)
				if err != nil {
					return err
				}
				hasLeafRef = true
				for _, pp := range outPages {
					entries = append(entries, pp)
					acquiredChildren = append(acquiredChildren, pp.ref.Page)
				}
				return nil
			}
		}
		for _, cand := range run {
			subPages, childHasLeafRef, _, subErr := c.cloneSubtreeSplit(cand.pageID, false)
			if subErr != nil {
				return subErr
			}
			if childHasLeafRef {
				hasLeafRef = true
			}
			for j, sp := range subPages {
				entryKey := cand.parentKey
				if j > 0 {
					entryKey = sp.key
				}
				entries = append(entries, internalRewriteEntry{key: entryKey, ref: sp.ref})
				acquiredChildren = append(acquiredChildren, sp.ref.Page)
			}
		}
		return nil
	}
	handleSubErr := func(subErr error) error {
		if rollbackErr := rollback(); rollbackErr != nil {
			if errors.Is(subErr, errVacuumSubtreeNotAllLeafRefs) {
				return rollbackErr
			}
			return errors.Join(subErr, rollbackErr)
		}
		return subErr
	}
	for i := uint16(0); i < count; i++ {
		keyView, childRef, err := n.GetInternalEntryRefView(i)
		if err != nil {
			return nil, nil, false, errors.Join(err, rollback())
		}
		keyCopy := append([]byte(nil), keyView...)
		switch childRef.Kind {
		case page.ChildRefLeafLog:
			hasLeafRef = true
			entries = append(entries, internalRewriteEntry{key: keyCopy, ref: childRef})
		case page.ChildRefPage:
			cand, eligible, candErr := c.inspectCoalesceCandidate(childRef.Page, keyCopy)
			if candErr != nil {
				return nil, nil, false, errors.Join(candErr, rollback())
			}
			if eligible {
				if len(pendingRun) > 0 {
					canJoin := cand.wantOpts == pendingRun[0].wantOpts && cand.leafLogRefs == pendingRun[0].leafLogRefs
					if canJoin {
						for _, prev := range pendingRun {
							if prev.pageID == cand.pageID {
								canJoin = false
								break
							}
						}
					}
					if canJoin {
						var orderErr error
						canJoin, orderErr = vacuumCoalesceCandidatesOrdered(pendingRun[len(pendingRun)-1], len(pendingRun) == 1, cand)
						if orderErr != nil {
							return nil, nil, false, errors.Join(orderErr, rollback())
						}
					}
					if !canJoin {
						if subErr := flushPendingRun(); subErr != nil {
							return nil, nil, false, handleSubErr(subErr)
						}
					}
				}
				pendingRun = append(pendingRun, cand)
				if vacuumCoalesceShouldCutRun(len(pendingRun), cand.pageID, cand.leafLogRefs) {
					if subErr := flushPendingRun(); subErr != nil {
						return nil, nil, false, handleSubErr(subErr)
					}
				}
				continue
			}
			if subErr := flushPendingRun(); subErr != nil {
				return nil, nil, false, handleSubErr(subErr)
			}
			subPages, childHasLeafRef, _, subErr := c.cloneSubtreeSplit(childRef.Page, false)
			if subErr != nil {
				return nil, nil, false, handleSubErr(subErr)
			}
			if childHasLeafRef {
				hasLeafRef = true
			}
			for j, sp := range subPages {
				entryKey := keyCopy
				if j > 0 {
					entryKey = sp.key
				}
				entries = append(entries, internalRewriteEntry{key: entryKey, ref: sp.ref})
				acquiredChildren = append(acquiredChildren, sp.ref.Page)
			}
		default:
			return nil, nil, false, errors.Join(fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", childRef.Kind, oldID), rollback())
		}
	}
	if subErr := flushPendingRun(); subErr != nil {
		return nil, nil, false, handleSubErr(subErr)
	}
	return entries, acquiredChildren, hasLeafRef, nil
}

func (c *vacuumSubtreeCloneCtx) finishInternalNode(oldID uint64, n *node.Node, entries []internalRewriteEntry, acquiredChildren []uint64) ([]internalRewriteEntry, bool, node.BuilderOptions, error) {
	key := vacuumSharedCollectionRootKey{sourcePager: c.sourcePager, sourceRootID: oldID}
	rollback := func() error {
		return c.shared.releaseRoots(acquiredChildren)
	}
	count := n.Count()

	if c.visitSourcePage != nil {
		c.visitSourcePage(oldID)
	}

	srcOpts := node.BuilderOptions{
		InternalBaseDelta:         n.InternalBaseDeltaEnabled() && !n.InternalPrefixCompressedEnabled(),
		InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
		InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
	}
	builderOpts := vacuumTargetInternalBuilderOptions(n, c.shared.buildOpts)
	var reusableID uint64
	var reusableBuf []byte
	if len(entries) <= int(count) {
		newID, err := c.shared.baseAlloc.Alloc(oldID)
		if err != nil {
			return nil, false, node.BuilderOptions{}, errors.Join(err, rollback())
		}
		buf := make([]byte, page.PageSize)
		low, high, hasFenceBounds, fenceErr := n.InternalFenceBounds()
		if fenceErr != nil {
			return nil, false, node.BuilderOptions{}, errors.Join(fenceErr, c.shared.freePages([]uint64{newID}), rollback())
		}
		trySinglePage := func(opts node.BuilderOptions) (fit bool, err error) {
			clear(buf)
			b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
			b.SetPageID(newID)
			if hasFenceBounds {
				b.SetInternalFenceBounds(low, high)
			}
			for _, e := range entries {
				if addErr := b.AddInternalChildRef(e.key, e.ref); addErr != nil {
					b.ReleaseScratch()
					if errors.Is(addErr, node.ErrNodeFull) {
						return false, nil
					}
					return false, addErr
				}
			}
			out := b.Finish()
			if writeErr := c.newPager.Write(newID, out.Data()); writeErr != nil {
				return false, writeErr
			}
			return true, nil
		}
		singleOpts := builderOpts
		fit, singleErr := trySinglePage(singleOpts)
		if singleErr != nil {
			return nil, false, node.BuilderOptions{}, errors.Join(singleErr, c.shared.freePages([]uint64{newID}), rollback())
		}
		if !fit && builderOpts != srcOpts {
			// Upgraded encoding overflowed a node that previously fit in a
			// single page; preserve source encoding so 1-to-1 dagBySource
			// subtree sharing is not lost to an unnecessary split.
			singleOpts = srcOpts
			fit, singleErr = trySinglePage(singleOpts)
			if singleErr != nil {
				return nil, false, node.BuilderOptions{}, errors.Join(singleErr, c.shared.freePages([]uint64{newID}), rollback())
			}
		}
		if fit {
			dagNode := &vacuumSharedPageNode{
				sourceKey:    key,
				hasSourceKey: true,
				destPageID:   newID,
				children:     acquiredChildren,
				refCount:     1,
			}
			c.shared.dagByDest[newID] = dagNode
			c.shared.dagBySource[key] = dagNode
			c.newlyAllocated++
			return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, true, singleOpts, nil
		}
		reusableID = newID
		reusableBuf = buf
	}

	var splitAllocIDs []uint64
	if reusableID != 0 {
		splitAllocIDs = append(splitAllocIDs, reusableID)
	}
	var written []vacuumWrittenInternalPage
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := c.shared.baseAlloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		splitAllocIDs = append(splitAllocIDs, pid)
		return pid, make([]byte, page.PageSize), nil
	}
	writePage := func(pid uint64, pageData []byte) error {
		children, err := extractInternalChildPageIDs(pageData)
		if err != nil {
			return err
		}
		if err := c.newPager.Write(pid, pageData); err != nil {
			return err
		}
		written = append(written, vacuumWrittenInternalPage{pid: pid, children: children})
		return nil
	}
	outPages, err := buildSplitInternalPages(entries, builderOpts, oldID, allocPage, writePage, reusableID, reusableBuf)
	if err != nil && errors.Is(err, node.ErrNodeFull) && builderOpts != srcOpts {
		// An oversized legacy separator cannot fit an empty upgraded page;
		// preserve the readable legacy encoding for this node so vacuum succeeds.
		if freeErr := c.shared.freePages(splitAllocIDs); freeErr != nil {
			return nil, false, node.BuilderOptions{}, errors.Join(err, freeErr, rollback())
		}
		splitAllocIDs = nil
		written = nil
		builderOpts = srcOpts
		outPages, err = buildSplitInternalPages(entries, builderOpts, oldID, allocPage, writePage, 0, nil)
	}
	if err != nil {
		return nil, false, node.BuilderOptions{}, errors.Join(err, c.shared.freePages(splitAllocIDs), rollback())
	}
	for _, wp := range written {
		dagNode := &vacuumSharedPageNode{
			destPageID: wp.pid,
			children:   wp.children,
			refCount:   1,
		}
		if len(outPages) == 1 && wp.pid == outPages[0].ref.Page {
			dagNode.sourceKey = key
			dagNode.hasSourceKey = true
			c.shared.dagBySource[key] = dagNode
		}
		c.shared.dagByDest[wp.pid] = dagNode
	}
	c.newlyAllocated += uint64(len(written))
	return outPages, true, builderOpts, nil
}

func (c *vacuumSubtreeCloneCtx) cloneSubtreeSplit(oldID uint64, isRoot bool) ([]internalRewriteEntry, bool, node.BuilderOptions, error) {
	key := vacuumSharedCollectionRootKey{sourcePager: c.sourcePager, sourceRootID: oldID}
	if existing := c.shared.dagBySource[key]; existing != nil && existing.refCount > 0 {
		existing.refCount++
		return []internalRewriteEntry{{ref: page.PageChildRef(existing.destPageID)}}, true, node.BuilderOptions{}, nil
	}
	if _, active := c.inProgress[oldID]; active {
		return nil, false, node.BuilderOptions{}, fmt.Errorf("vacuum: cycle detected at page %d", oldID)
	}
	c.inProgress[oldID] = struct{}{}
	defer delete(c.inProgress, oldID)

	data, err := c.sourcePager.Get(oldID)
	if err != nil {
		return nil, false, node.BuilderOptions{}, err
	}
	n := node.NewNode(data)
	switch n.Type() {
	case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
		return nil, false, node.BuilderOptions{}, errVacuumSubtreeNotAllLeafRefs
	case page.PageTypeInternal:
	default:
		return nil, false, node.BuilderOptions{}, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), oldID)
	}

	entries, acquiredChildren, hasLeafRef, err := c.acquireInternalChildren(oldID, n)
	if err != nil {
		return nil, false, node.BuilderOptions{}, err
	}
	if !hasLeafRef {
		if rollbackErr := c.shared.releaseRoots(acquiredChildren); rollbackErr != nil {
			return nil, false, node.BuilderOptions{}, rollbackErr
		}
		return nil, false, node.BuilderOptions{}, errVacuumSubtreeNotAllLeafRefs
	}
	// Collapse redundant single-child root levels created by coalescing (for
	// example when coalescing sparse height>=2 children reduces a multi-child
	// height-3 root down to 1 height-2 child).
	if isRoot && n.Count() > 1 && len(entries) == 1 && entries[0].ref.Kind == page.ChildRefPage {
		if c.visitSourcePage != nil {
			c.visitSourcePage(oldID)
		}
		return []internalRewriteEntry{{ref: entries[0].ref}}, true, node.BuilderOptions{}, nil
	}
	return c.finishInternalNode(oldID, n, entries, acquiredChildren)
}

func (s *vacuumSharedCollectionRoots) releaseDAGDest(destPageID uint64) (bool, error) {
	if s == nil || destPageID == 0 {
		return false, nil
	}
	rootNode, ok := s.dagByDest[destPageID]
	if !ok || rootNode == nil {
		return false, nil
	}
	if rootNode.refCount <= 0 {
		return true, fmt.Errorf("vacuum: double-release of shared collection page %d", destPageID)
	}
	var toFree []uint64
	stack := []*vacuumSharedPageNode{rootNode}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n.refCount <= 0 {
			return true, fmt.Errorf("vacuum: double-release of shared collection page %d", n.destPageID)
		}
		n.refCount--
		if n.refCount > 0 {
			continue
		}
		delete(s.dagByDest, n.destPageID)
		if n.hasSourceKey {
			if cur := s.dagBySource[n.sourceKey]; cur == n {
				delete(s.dagBySource, n.sourceKey)
			}
		}
		toFree = append(toFree, n.destPageID)
		for _, childID := range n.children {
			if child := s.dagByDest[childID]; child != nil {
				stack = append(stack, child)
			}
		}
	}
	return true, s.freePages(toFree)
}

func (s *vacuumSharedCollectionRoots) releaseDest(destRootID uint64) (bool, error) {
	if s == nil || destRootID == 0 {
		return false, nil
	}
	if entry, ok := s.byDest[destRootID]; ok && entry != nil {
		if entry.refCount <= 0 {
			return true, fmt.Errorf("vacuum: double-release of shared collection root %d", destRootID)
		}
		entry.refCount--
		if entry.refCount > 0 {
			return true, nil
		}
		delete(s.byDest, destRootID)
		delete(s.bySource, entry.key)
		return true, s.freePages(entry.pages)
	}
	return s.releaseDAGDest(destRootID)
}

func (s *vacuumSharedCollectionRoots) releaseRoots(destRootIDs []uint64) error {
	if s == nil || len(destRootIDs) == 0 {
		return nil
	}
	var errs []error
	for _, id := range destRootIDs {
		if _, err := s.releaseDest(id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// countRetiredDAGPagesBounded counts destination pages reachable from the
// retiring DAG-managed destRootIDs that would be freed (remaining refCount -> 0)
// when all roots in destRootIDs are released together, stopping early at any
// node retained by the successor (present in retained), any node whose remaining
// refCount stays > 0 (still pinned by another holder outside destRootIDs), or
// when count exceeds maxPages.
func (s *vacuumSharedCollectionRoots) countRetiredDAGPagesBounded(destRootIDs []uint64, retained map[uint64]struct{}, maxPages uint64) (uint64, bool) {
	if s == nil || len(destRootIDs) == 0 {
		return 0, false
	}
	var stack []*vacuumSharedPageNode
	for _, id := range destRootIDs {
		if n := s.dagByDest[id]; n != nil && n.refCount > 0 {
			stack = append(stack, n)
		}
	}
	if len(stack) == 0 {
		return 0, false
	}
	rem := make(map[uint64]int, len(stack))
	var count uint64
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n == nil {
			continue
		}
		if _, ok := retained[n.destPageID]; ok {
			continue
		}
		r, seen := rem[n.destPageID]
		if !seen {
			r = n.refCount
		}
		r--
		rem[n.destPageID] = r
		if r > 0 {
			continue
		}
		count++
		if count > maxPages {
			return count, true
		}
		for _, childID := range n.children {
			if child := s.dagByDest[childID]; child != nil {
				stack = append(stack, child)
			}
		}
	}
	return count, false
}

// exclusivePages returns destination pages owned exclusively by the complete
// set of destRootIDs (such as olderReplacement at final cutover). For
// DAG-managed roots, it simulates releasing all roots in destRootIDs together
// using temporary refcounts and collects every node whose remaining refCount
// reaches 0 — accurately capturing shared descendants owned exclusively by
// multiple roots in destRootIDs while stopping at any node still pinned by a
// holder outside destRootIDs.
func (s *vacuumSharedCollectionRoots) exclusivePages(destRootIDs []uint64) []uint64 {
	if s == nil || len(destRootIDs) == 0 {
		return nil
	}
	var out []uint64
	var stack []*vacuumSharedPageNode
	var nonDAGRem map[uint64]int
	for _, id := range destRootIDs {
		if entry := s.byDest[id]; entry != nil {
			if nonDAGRem == nil {
				nonDAGRem = make(map[uint64]int)
			}
			r, seen := nonDAGRem[id]
			if !seen {
				r = entry.refCount
			}
			r--
			nonDAGRem[id] = r
			if r == 0 {
				out = append(out, entry.pages...)
			}
			continue
		}
		if rootNode := s.dagByDest[id]; rootNode != nil && rootNode.refCount > 0 {
			stack = append(stack, rootNode)
		}
	}
	if len(stack) == 0 {
		return out
	}
	rem := make(map[uint64]int, len(stack))
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n == nil {
			continue
		}
		r, seen := rem[n.destPageID]
		if !seen {
			r = n.refCount
		}
		r--
		rem[n.destPageID] = r
		if r > 0 {
			continue
		}
		out = append(out, n.destPageID)
		for _, childID := range n.children {
			if child := s.dagByDest[childID]; child != nil {
				stack = append(stack, child)
			}
		}
	}
	return out
}

func (s *vacuumSharedCollectionRoots) freePages(pages []uint64) error {
	if len(pages) == 0 {
		return nil
	}
	if s.sharedBase != nil {
		return s.sharedBase.release(s.baseAlloc, pages)
	}
	if freer, ok := s.baseAlloc.(vacuumRetiredPageFreer); ok {
		return freeVacuumRetired(freer, pages)
	}
	var errs []error
	for _, pageID := range pages {
		if pageID == 0 {
			continue
		}
		if err := s.baseAlloc.Free(pageID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func vacuumBuildCollectionBasis(ctx context.Context, old *collectionBasis, snap *Snapshot, token collectionToken, alloc vacuumCollectionAllocator, newPager *pager.Pager, visitSourcePage func(uint64)) (*collectionBasis, int, error) {
	return vacuumBuildCollectionBasisWithOptions(ctx, old, snap, token, alloc, newPager, bulk.BuildOptions{}, visitSourcePage)
}

func vacuumBuildCollectionBasisWithOptions(ctx context.Context, old *collectionBasis, snap *Snapshot, token collectionToken, alloc vacuumCollectionAllocator, newPager *pager.Pager, buildOpts bulk.BuildOptions, visitSourcePage func(uint64)) (*collectionBasis, int, error) {
	basis, dirty, _, err := vacuumBuildCollectionBasisWithShared(ctx, old, snap, token, alloc, newPager, buildOpts, visitSourcePage, nil)
	return basis, dirty, err
}

func vacuumBuildCollectionBasisWithShared(ctx context.Context, old *collectionBasis, snap *Snapshot, token collectionToken, alloc vacuumCollectionAllocator, newPager *pager.Pager, buildOpts bulk.BuildOptions, visitSourcePage func(uint64), shared *vacuumSharedCollectionRoots) (*collectionBasis, int, uint64, error) {
	return vacuumBuildCollectionBasisWithSharedAndAnchor(ctx, old, snap, token, alloc, newPager, buildOpts, visitSourcePage, shared, true)
}

func vacuumBuildCollectionBasisWithSharedAndAnchor(ctx context.Context, old *collectionBasis, snap *Snapshot, token collectionToken, alloc vacuumCollectionAllocator, newPager *pager.Pager, buildOpts bulk.BuildOptions, visitSourcePage func(uint64), shared *vacuumSharedCollectionRoots, updateAnchor bool) (*collectionBasis, int, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if snap == nil || alloc == nil || newPager == nil {
		return nil, 0, 0, errors.New("vacuum: missing collection basis input")
	}
	entries, err := vacuumCollectCollectionEntries(ctx, snap)
	if err != nil {
		return nil, 0, 0, err
	}
	var newlyAllocatedPages uint64
	reclaim := func(destRootID uint64, pages []uint64) error {
		if shared != nil && destRootID != 0 {
			handled, err := shared.releaseDest(destRootID)
			if handled {
				return err
			}
		}
		var errs []error
		for _, pageID := range pages {
			if pageID == 0 {
				continue
			}
			if err := alloc.Free(pageID); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
	clone := func(descriptorKey []byte, rootIndex int, sourceRootID uint64) (uint64, []uint64, error) {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		if shared != nil && !primaryarena.IsPage(sourceRootID) {
			colKey := vacuumStreamedCollectionKey{
				sourcePager:   snap.idx.pager,
				descriptorKey: string(descriptorKey),
				rootIndex:     rootIndex,
			}
			destRootID, newlyAlloc, usedStreamed, err := shared.acquireStreamedOrPatch(snap.idx.pager, colKey, sourceRootID, newPager, buildOpts, visitSourcePage, updateAnchor)
			if err != nil {
				return 0, nil, err
			}
			if usedStreamed {
				newlyAllocatedPages += newlyAlloc
				return destRootID, nil, nil
			}
			destRootID, pages, newlyAlloc, usedShared, err := shared.acquire(snap.idx.pager, sourceRootID, buildOpts, func(a vacuumCollectionAllocator) (uint64, error) {
				return vacuumCopyCollectionRootWithOptionsAndObserver(snap.idx.pager, sourceRootID, a, newPager, buildOpts, visitSourcePage)
			})
			if err != nil {
				return 0, nil, err
			}
			if usedShared {
				newlyAllocatedPages += newlyAlloc
				return destRootID, pages, nil
			}
		}
		recordingAlloc := newVacuumRecordingAllocator(alloc)
		destRootID, err := vacuumCopyCollectionRootWithOptionsAndObserver(snap.idx.pager, sourceRootID, recordingAlloc, newPager, buildOpts, visitSourcePage)
		if err != nil {
			return 0, nil, errors.Join(err, reclaim(0, recordingAlloc.pages))
		}
		newlyAllocatedPages += uint64(len(recordingAlloc.pages))
		return destRootID, recordingAlloc.pages, nil
	}
	next, dirty, err := reconcileCollectionBasisEntriesWithKey(old, entries, token, clone, reclaim)
	if err != nil {
		return nil, 0, 0, err
	}
	next.snapshot = snap
	if updateAnchor && shared != nil {
		if old != nil && old.snapshot != nil && old.snapshot.idx != nil {
			shared.pruneUnprotectedBasisMappings(old.snapshot.idx.pager, old, next)
		}
		if snap != nil && snap.idx != nil {
			shared.syncBasisStreamedAnchors(snap.idx.pager, next)
		}
	}
	return next, dirty, newlyAllocatedPages, nil
}

func decodeCollectionRootDescriptorRootIDs(key, val []byte, allowList bool) ([]uint64, error) {
	if len(val) == 0 && allowList {
		return nil, nil
	}
	if !allowList {
		if len(val) != 8 {
			return nil, &collectionRootDescriptorShapeError{key: append([]byte(nil), key...), length: len(val)}
		}
		return []uint64{binary.BigEndian.Uint64(val)}, nil
	}
	if len(val)%8 != 0 {
		return nil, &collectionRootDescriptorShapeError{key: append([]byte(nil), key...), length: len(val), overlay: true}
	}
	out := make([]uint64, len(val)/8)
	for i := range out {
		out[i] = binary.BigEndian.Uint64(val[i*8 : (i+1)*8])
	}
	return out, nil
}

func newDescriptorReadAheadWindow(reader tree.ValueLogReader) *valuelog.ReadAheadWindow {
	win := &valuelog.ReadAheadWindow{}
	switch r := reader.(type) {
	case snapshotLogs:
		win.EnableSnapshotFrameReuse()
	case valueReader:
		if _, ok := r.vlogs.(snapshotLogs); ok {
			win.EnableSnapshotFrameReuse()
		}
	case *valueReader:
		if r != nil {
			if _, ok := r.vlogs.(snapshotLogs); ok {
				win.EnableSnapshotFrameReuse()
			}
		}
	}
	return win
}

func vacuumCollectionRootDescriptorValue(reader tree.ValueLogReader, key []byte, val []byte, ptr page.ValuePtr, flags byte, scratch []byte, win *valuelog.ReadAheadWindow) ([]byte, []byte, error) {
	if flags&node.FlagPointer == 0 {
		return val, scratch, nil
	}
	if reader == nil {
		return nil, scratch, fmt.Errorf("vacuum: collection root descriptor %q is pointer-backed without value reader", string(key))
	}
	if win != nil {
		if winReader, ok := reader.(unsafeToWindowReader); ok {
			resolved, usedDst, err := winReader.ReadUnsafeToWithWindow(ptr, scratch[:0], win)
			if err != nil {
				return nil, scratch, fmt.Errorf("vacuum: read pointer-backed collection root descriptor %q: %w", string(key), err)
			}
			if usedDst {
				scratch = resolved
			}
			return resolved, scratch, nil
		}
	}
	if toReader, ok := reader.(vacuumUnsafeToReader); ok {
		resolved, usedDst, err := toReader.ReadUnsafeTo(ptr, scratch[:0])
		if err != nil {
			return nil, scratch, fmt.Errorf("vacuum: read pointer-backed collection root descriptor %q: %w", string(key), err)
		}
		if usedDst {
			scratch = resolved
		}
		return resolved, scratch, nil
	}
	if appender, ok := reader.(vacuumUnsafeAppendReader); ok {
		resolved, err := appender.ReadUnsafeAppend(ptr, scratch[:0])
		if err != nil {
			return nil, scratch, fmt.Errorf("vacuum: read pointer-backed collection root descriptor %q: %w", string(key), err)
		}
		return resolved, resolved, nil
	}
	resolved, err := reader.ReadUnsafe(ptr)
	if err != nil {
		return nil, scratch, fmt.Errorf("vacuum: read pointer-backed collection root descriptor %q: %w", string(key), err)
	}
	return resolved, scratch, nil
}

func vacuumRewriteCollectionRoots(oldPager *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, alloc vacuumAllocator, newPager *pager.Pager) ([]vacuumCollectionRootReplacement, error) {
	return vacuumRewriteCollectionRootsWithOptions(oldPager, reader, systemRootID, alloc, newPager, bulk.BuildOptions{})
}

func vacuumRewriteCollectionRootsWithOptions(oldPager *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, alloc vacuumAllocator, newPager *pager.Pager, buildOpts bulk.BuildOptions) ([]vacuumCollectionRootReplacement, error) {
	descriptors, err := vacuumCollectCollectionRootDescriptors(oldPager, reader, systemRootID)
	if err != nil || len(descriptors) == 0 {
		return nil, err
	}

	return vacuumRewriteCollectionRootDescriptors(descriptors, func(descriptor vacuumCollectionRootDescriptor) (uint64, error) {
		return vacuumCopyCollectionRootWithOptionsAndObserver(oldPager, descriptor.rootID, alloc, newPager, buildOpts, nil)
	}, "vacuum: copy collection root")
}

func vacuumRewriteCollectionRootDescriptors(descriptors []vacuumCollectionRootDescriptor, rewriteRoot vacuumCollectionRootRewriteFunc, errPrefix string) ([]vacuumCollectionRootReplacement, error) {
	if len(descriptors) == 0 {
		return nil, nil
	}
	if rewriteRoot == nil {
		return nil, errors.New(errPrefix + ": missing rewrite function")
	}

	rootRemap := make(map[uint64]uint64, len(descriptors))
	type descriptorRewriteState struct {
		key     []byte
		rootIDs []uint64
		changed bool
	}
	statesByKey := make(map[string]*descriptorRewriteState, len(descriptors))
	for _, descriptor := range descriptors {
		key := string(descriptor.key)
		state := statesByKey[key]
		if state == nil {
			state = &descriptorRewriteState{
				key:     append([]byte(nil), descriptor.key...),
				rootIDs: append([]uint64(nil), descriptor.rootIDs...),
			}
			statesByKey[key] = state
		}
		oldRoot := descriptor.rootID
		newRoot := oldRoot
		if oldRoot != 0 {
			if existing, ok := rootRemap[oldRoot]; ok {
				newRoot = existing
			} else {
				var err error
				newRoot, err = rewriteRoot(descriptor)
				if err != nil {
					return nil, fmt.Errorf("%s %q: %w", errPrefix, string(descriptor.key), err)
				}
				rootRemap[oldRoot] = newRoot
			}
		}
		if newRoot != oldRoot {
			if descriptor.rootIndex < 0 || descriptor.rootIndex >= len(state.rootIDs) {
				return nil, fmt.Errorf("%s %q: malformed descriptor root index %d", errPrefix, string(descriptor.key), descriptor.rootIndex)
			}
			state.rootIDs[descriptor.rootIndex] = newRoot
			state.changed = true
		}
	}
	replacements := make([]vacuumCollectionRootReplacement, 0, len(statesByKey))
	for _, state := range statesByKey {
		if !state.changed {
			continue
		}
		replacements = append(replacements, vacuumCollectionRootReplacement{
			key:   state.key,
			value: encodeCollectionRootDescriptorRootIDs(state.rootIDs),
		})
	}
	if len(replacements) == 0 {
		return nil, nil
	}
	sort.Slice(replacements, func(i, j int) bool {
		return bytes.Compare(replacements[i].key, replacements[j].key) < 0
	})
	return replacements, nil
}

func encodeCollectionRootDescriptorRootID(rootID uint64) []byte {
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint64(encoded, rootID)
	return encoded
}

func encodeCollectionRootDescriptorRootIDs(rootIDs []uint64) []byte {
	if len(rootIDs) == 1 {
		return encodeCollectionRootDescriptorRootID(rootIDs[0])
	}
	encoded := make([]byte, len(rootIDs)*8)
	for i, rootID := range rootIDs {
		binary.BigEndian.PutUint64(encoded[i*8:(i+1)*8], rootID)
	}
	return encoded
}

type vacuumCollectionRootKind uint8

const (
	vacuumCollectionRootCloneFallback vacuumCollectionRootKind = iota
	vacuumCollectionRootAllLeafRefs
	vacuumCollectionRootPurePager
)

type vacuumCollectionRootInspection struct {
	kind           vacuumCollectionRootKind
	entryRevisions bool
}

// vacuumInspectCollectionRootWithObserver classifies a source collection root
// while invoking visitSourcePage on every visited source page. A root qualifies
// for pure-pager bulk repacking only when every visited page is PageTypeLeaf or
// PageTypeInternal, zero ChildRefLeafLog references exist, and zero
// PageTypePrimaryDirectory pages exist. Any leaf with EntryRevisions enabled
// propagates EntryRevisions=true to the repacked build options.
func vacuumInspectCollectionRootWithObserver(p *pager.Pager, rootID uint64, visitSourcePage func(uint64)) (vacuumCollectionRootInspection, error) {
	if p == nil {
		return vacuumCollectionRootInspection{}, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return vacuumCollectionRootInspection{}, errors.New("vacuum: missing root id")
	}

	var (
		leafRefs            int
		pagerLeaves         int
		hasPrimaryDirectory bool
		hasDirtyTwig        bool
		entryRevisions      bool
		visited             = newFragmentationPageSet(p.PageCount())
	)
	var walk func(uint64) error
	walk = func(id uint64) error {
		if !visited.add(id) {
			return nil
		}
		if visitSourcePage != nil {
			visitSourcePage(id)
		}
		data, err := p.Get(id)
		if err != nil {
			return err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() {
				hasDirtyTwig = true
				return nil
			}
			if n.HasInternalTwigMeta() {
				hasDirtyTwig = true
				metaID := n.InternalTwigMetaPageID()
				if metaID == 0 {
					return node.ErrCorruptedNode
				}
				if visited.add(metaID) {
					if visitSourcePage != nil {
						visitSourcePage(metaID)
					}
					metaData, mErr := p.Get(metaID)
					if mErr != nil {
						return mErr
					}
					mv, pErr := node.ParseTwigMetaView(metaData)
					if pErr != nil {
						return pErr
					}
					bloomID := mv.BloomPageID()
					if bloomID == 0 {
						return node.ErrCorruptedNode
					}
					if visited.add(bloomID) {
						if visitSourcePage != nil {
							visitSourcePage(bloomID)
						}
						bloomData, bErr := p.Get(bloomID)
						if bErr != nil {
							return bErr
						}
						if kind, kErr := node.TwigMetaPageKind(bloomData); kErr != nil || kind != node.TwigMetaKindBloom {
							return node.ErrCorruptedNode
						}
					}
				}
			}
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				_, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return err
				}
				if childRef.Kind == page.ChildRefLeafLog {
					leafRefs++
					continue
				}
				if childRef.Kind != page.ChildRefPage {
					return fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", childRef.Kind, id)
				}
				if err := walk(childRef.Page); err != nil {
					return err
				}
			}
			return nil
		case page.PageTypePrimaryDirectory:
			if _, err := node.DecodePrimaryDirectory(data); err != nil {
				return err
			}
			hasPrimaryDirectory = true
			return nil
		case page.PageTypeLeaf:
			pagerLeaves++
			if n.LeafEntryRevisionsEnabled() {
				entryRevisions = true
			}
			return nil
		default:
			return fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	if err := walk(rootID); err != nil {
		return vacuumCollectionRootInspection{}, err
	}
	if hasPrimaryDirectory || hasDirtyTwig {
		return vacuumCollectionRootInspection{kind: vacuumCollectionRootCloneFallback}, nil
	}
	if leafRefs > 0 && pagerLeaves == 0 {
		return vacuumCollectionRootInspection{kind: vacuumCollectionRootAllLeafRefs}, nil
	}
	if pagerLeaves > 0 && leafRefs == 0 {
		return vacuumCollectionRootInspection{
			kind:           vacuumCollectionRootPurePager,
			entryRevisions: entryRevisions,
		}, nil
	}
	return vacuumCollectionRootInspection{kind: vacuumCollectionRootCloneFallback}, nil
}

func vacuumCopyCollectionRoot(oldPager *pager.Pager, rootID uint64, alloc vacuumAllocator, newPager *pager.Pager) (uint64, error) {
	return vacuumCopyCollectionRootWithOptionsAndObserver(oldPager, rootID, alloc, newPager, bulk.BuildOptions{}, nil)
}

func vacuumCopyCollectionRootWithObserver(oldPager *pager.Pager, rootID uint64, alloc vacuumAllocator, newPager *pager.Pager, visitSourcePage func(uint64)) (uint64, error) {
	return vacuumCopyCollectionRootWithOptionsAndObserver(oldPager, rootID, alloc, newPager, bulk.BuildOptions{}, visitSourcePage)
}

func vacuumCopyCollectionRootWithOptionsAndObserver(oldPager *pager.Pager, rootID uint64, alloc vacuumAllocator, newPager *pager.Pager, buildOpts bulk.BuildOptions, visitSourcePage func(uint64)) (uint64, error) {
	if rootID == 0 {
		return 0, nil
	}
	if oldPager == nil || newPager == nil || alloc == nil {
		return 0, errors.New("vacuum: missing pager/allocator")
	}

	inspected, err := vacuumInspectCollectionRootWithObserver(oldPager, rootID, visitSourcePage)
	if err != nil {
		return 0, err
	}
	switch inspected.kind {
	case vacuumCollectionRootAllLeafRefs:
		// vacuumInspectCollectionRootWithObserver already invoked visitSourcePage
		// once per source page; pass nil here to avoid double observer calls.
		return vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(
			oldPager,
			rootID,
			newPager,
			alloc,
			false,
			buildOpts.InternalPrefixCompression,
			buildOpts.InternalCompactChildRefs,
			nil,
		)
	case vacuumCollectionRootPurePager:
		opts := buildOpts
		opts.LeafPageLog = nil
		opts.EntryRevisions = inspected.entryRevisions
		// Preserve tombstones verbatim so overlay/delta collection roots (e.g.
		// BufferedIndexedOverlayRoots) continue masking deleted entries in older
		// base roots after repacking.
		iter := tree.New(oldPager, nil, rootID).IteratorWithOptions(nil, nil, tree.IteratorOptions{
			Mode:              tree.IteratorModePointerProjection,
			IncludeTombstones: true,
		})
		destRootID, buildErr := bulk.BuildWithOptions(iter, alloc, newPager, opts)
		err := errors.Join(buildErr, iter.Error(), iter.Close())
		if err != nil {
			return 0, err
		}
		return destRootID, nil
	default:
		// Source pages were already observed during inspection above.
		return vacuumClonePagerTreeWithLeafRefsWithObserver(oldPager, rootID, alloc, newPager, false, nil)
	}
}

// treeUsesAllOuterLeafRefs reports whether rootID is an outer-leaf B+Tree whose
// every leaf child is a ChildRefLeafLog (at least one leaf ref and zero
// pager-backed leaves or primary directories). Unlike
// vacuumCollectLeafRefChildrenIfComplete, it allocates no slice or key copies,
// validates leaf-log internal pages linearly, and walks pager children lazily
// in forward slot order so it stops immediately on the first pager-backed leaf
// or primary directory.
func treeUsesAllOuterLeafRefs(p *pager.Pager, rootID uint64) (bool, error) {
	if p == nil {
		return false, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return false, errors.New("vacuum: missing root id")
	}
	allOuter, hasLeafRef, err := treeUsesAllOuterLeafRefsWalk(p, rootID)
	if err != nil || !allOuter {
		return false, err
	}
	return hasLeafRef, nil
}

func treeUsesAllOuterLeafRefsWalk(p *pager.Pager, id uint64) (allOuter bool, hasLeafRef bool, err error) {
	data, err := p.Get(id)
	if err != nil {
		return false, false, err
	}
	n := node.NewNodeView(data)
	switch n.Type() {
	case page.PageTypeInternal:
		if n.Count() == 0 {
			return true, false, nil
		}
		if n.InternalLeafLogRefsEnabled() {
			if n.IsTwigMetaPage() || n.HasInternalTwigMeta() {
				return false, false, nil
			}
			// Validate all leaf-ref entries in a single linear,
			// allocation-free pass without reconstructing separator keys.
			if err := n.ValidateInternalLeafLogRefs(); err != nil {
				return false, false, err
			}
			return true, true, nil
		}
		it, err := n.NewInternalChildIter()
		if err != nil {
			return false, false, err
		}
		for {
			childID, ok, err := it.Next()
			if err != nil {
				return false, false, err
			}
			if !ok {
				return true, hasLeafRef, nil
			}
			childAllOuter, childHasLeafRef, err := treeUsesAllOuterLeafRefsWalk(p, childID)
			if err != nil || !childAllOuter {
				return false, false, err
			}
			if childHasLeafRef {
				hasLeafRef = true
			}
		}
	case page.PageTypePrimaryDirectory:
		if _, err := node.DecodePrimaryDirectory(data); err != nil {
			return false, false, err
		}
		return false, false, nil
	case page.PageTypeLeaf:
		return false, false, nil
	default:
		return false, false, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
	}
}

func vacuumCollectLeafRefChildrenIfComplete(p *pager.Pager, rootID uint64) ([]vacuumLeafChild, bool, error) {
	if p == nil {
		return nil, false, errors.New("vacuum: missing pager")
	}
	if rootID == 0 {
		return nil, false, errors.New("vacuum: missing root id")
	}

	out := make([]vacuumLeafChild, 0, 1024)
	var walk func(uint64, []byte) (bool, error)
	walk = func(id uint64, inherited []byte) (bool, error) {
		data, err := p.Get(id)
		if err != nil {
			return false, err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() || n.HasInternalTwigMeta() {
				return false, nil
			}
			count := n.Count()
			for i := uint16(0); i < count; i++ {
				keyView, childRef, err := n.GetInternalEntryRefView(i)
				if err != nil {
					return false, err
				}
				// A page-local first key may be empty. The parent separator
				// supplies its lower bound across repacked page boundaries.
				if i == 0 && len(inherited) != 0 {
					keyView = inherited
				}
				if childRef.Kind == page.ChildRefLeafLog {
					out = append(out, vacuumLeafChild{
						key:      append([]byte(nil), keyView...),
						childRef: childRef,
					})
					continue
				}
				allLeafRefs, err := walk(childRef.Page, append([]byte(nil), keyView...))
				if err != nil || !allLeafRefs {
					return allLeafRefs, err
				}
			}
			return true, nil
		case page.PageTypePrimaryDirectory:
			if _, err := node.DecodePrimaryDirectory(data); err != nil {
				return false, err
			}
			return false, nil
		case page.PageTypeLeaf:
			return false, nil
		default:
			return false, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	allLeafRefs, err := walk(rootID, nil)
	if err != nil || !allLeafRefs {
		return nil, allLeafRefs, err
	}
	if len(out) == 0 {
		return nil, false, nil
	}
	return out, true, nil
}

func (db *DB) vacuumBuildSystemRoot(oldPager *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, alloc vacuumAllocator, newPager *pager.Pager, opts bulk.BuildOptions, replacements []vacuumCollectionRootReplacement) (uint64, bool, error) {
	sysRoot, leafAppended, _, err := db.vacuumBuildSystemRootWithValuePtrDelta(oldPager, reader, systemRootID, alloc, newPager, opts, replacements)
	return sysRoot, leafAppended, err
}

func (db *DB) vacuumBuildSystemRootWithValuePtrDelta(oldPager *pager.Pager, reader tree.ValueLogReader, systemRootID uint64, alloc vacuumAllocator, newPager *pager.Pager, opts bulk.BuildOptions, replacements []vacuumCollectionRootReplacement) (uint64, bool, bool, error) {
	appendOuterLeaves := db != nil && db.systemRootUsesOuterLeaves()
	opts.LeafPageLog = nil
	if appendOuterLeaves {
		if db.leafPageLog == nil {
			return 0, false, false, errors.New("vacuum: leaf page log not configured")
		}
		opts.LeafPageLog = db.leafPageLog
	}
	sysIter := tree.New(oldPager, reader, systemRootID).IteratorWithOptions(nil, nil, tree.IteratorOptions{
		Mode: tree.IteratorModePointerProjection,
	})
	var rewriteIter *vacuumSystemRootRewriteIterator
	if len(replacements) > 0 {
		rewriteIter = &vacuumSystemRootRewriteIterator{
			base:         sysIter,
			replacements: replacements,
		}
		sysIter = rewriteIter
	}
	sysRoot, err := bulk.BuildWithOptions(sysIter, alloc, newPager, opts)
	err = errors.Join(err, sysIter.Close())
	valuePtrRemoved := rewriteIter != nil && rewriteIter.replacedPointerBacked
	if err != nil || !appendOuterLeaves {
		return sysRoot, false, valuePtrRemoved, err
	}
	if err := db.vacuumFinishOuterLeafBuild(newPager, sysRoot); err != nil {
		return 0, false, valuePtrRemoved, err
	}
	return sysRoot, true, valuePtrRemoved, nil
}

// Complete the original outer-leaf producer before capturing a rebuilt root.
// Both user and system materialization use this same flush/registration edge.
func (db *DB) vacuumFinishOuterLeafBuild(newPager *pager.Pager, root uint64) error {
	if err := db.leafPageLog.Flush(); err != nil {
		return err
	}
	registered, err := db.registerLeafPageLogSegmentsForPublish()
	if err != nil {
		return err
	}
	if !registered {
		if err := db.valueLogManager.Refresh(); err != nil {
			return err
		}
		// Segment reporting is optional. Recover the exact appended leaf IDs
		// from the rebuilt tree so manifest staging includes them too.
		references := make(map[uint32]struct{})
		if err := leafrefscan.WalkRoots(context.Background(), []uint64{root}, newPager.Get, nil, func(ptr page.LeafLogPtr) error {
			references[ptr.ValueLogFileID()] = struct{}{}
			return nil
		}); err != nil {
			return err
		}
		if err := db.requireDurableValueLogReferencesRegisteredV1(references); err != nil {
			return err
		}
		for fileID := range references {
			db.queueLeafGenerationWritableFileID(fileID)
		}
	}
	return nil
}

type vacuumSystemRootRewriteIterator struct {
	base                  iterator.UnsafeIterator
	replacements          []vacuumCollectionRootReplacement
	replacedPointerBacked bool
}

func (it *vacuumSystemRootRewriteIterator) Valid() bool {
	return it != nil && it.base != nil && it.base.Valid()
}

func (it *vacuumSystemRootRewriteIterator) Next() {
	it.base.Next()
}

func (it *vacuumSystemRootRewriteIterator) Seek(key []byte) {
	it.base.Seek(key)
}

func (it *vacuumSystemRootRewriteIterator) replacement() ([]byte, bool) {
	if it == nil || it.base == nil || len(it.replacements) == 0 || !it.base.Valid() {
		return nil, false
	}
	key := it.base.UnsafeKey()
	idx := sort.Search(len(it.replacements), func(i int) bool {
		return bytes.Compare(it.replacements[i].key, key) >= 0
	})
	if idx >= len(it.replacements) || !bytes.Equal(it.replacements[idx].key, key) {
		return nil, false
	}
	return it.replacements[idx].value, true
}

func (it *vacuumSystemRootRewriteIterator) UnsafeKey() []byte {
	return it.base.UnsafeKey()
}

func (it *vacuumSystemRootRewriteIterator) noteReplacedBasePointer() {
	if it == nil || it.base == nil || it.replacedPointerBacked {
		return
	}
	_, oldPtr, oldFlags := it.base.UnsafeEntry()
	if oldFlags&node.FlagPointer != 0 && page.IsValueLogFileID(oldPtr.FileID) {
		it.replacedPointerBacked = true
	}
}

func (it *vacuumSystemRootRewriteIterator) UnsafeValue() []byte {
	if val, ok := it.replacement(); ok {
		it.noteReplacedBasePointer()
		return val
	}
	return it.base.UnsafeValue()
}

func (it *vacuumSystemRootRewriteIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	if val, ok := it.replacement(); ok {
		it.noteReplacedBasePointer()
		return val, page.ValuePtr{}, node.FlagInline
	}
	return it.base.UnsafeEntry()
}

func (it *vacuumSystemRootRewriteIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if val, ok := it.replacement(); ok {
		it.noteReplacedBasePointer()
		return val, page.ValuePtr{}, node.FlagInline, page.LegacyEntryRevision
	}
	return iterator.UnsafeEntryWithRevision(it.base)
}

func (it *vacuumSystemRootRewriteIterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *vacuumSystemRootRewriteIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *vacuumSystemRootRewriteIterator) KeyCopy(dst []byte) []byte {
	key := it.UnsafeKey()
	if key == nil {
		return nil
	}
	return append(dst[:0], key...)
}

func (it *vacuumSystemRootRewriteIterator) ValueCopy(dst []byte) []byte {
	val := it.UnsafeValue()
	if val == nil {
		return nil
	}
	return append(dst[:0], val...)
}

func (it *vacuumSystemRootRewriteIterator) IsDeleted() bool {
	return it.base.IsDeleted()
}

func (it *vacuumSystemRootRewriteIterator) Error() error {
	return it.base.Error()
}

func (it *vacuumSystemRootRewriteIterator) Close() error {
	if it == nil || it.base == nil {
		return nil
	}
	return it.base.Close()
}

func (it *vacuumSystemRootRewriteIterator) Domain() (start, end []byte) {
	return it.base.Domain()
}
