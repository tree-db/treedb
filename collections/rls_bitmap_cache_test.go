package collections

import (
	"fmt"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/internal/ordinalset"
)

func TestRLSBitmapCache_DomainSeparationAndPolicyInvalidation(t *testing.T) {
	var cache rlsTenantBitmapCache
	textSet, err := ordinalset.FromSortedU32([]uint32{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	vecSet, err := ordinalset.FromSortedU32([]uint32{10, 20})
	if err != nil {
		t.Fatal(err)
	}

	tKey := rlsTextBitmapKey{
		collectionName:        "docs",
		collectionIncarnation: 1,
		indexName:             "idx",
		textRootGeneration:    5,
		policyGeneration:      cache.PolicyGeneration("docs"),
		tenantID:              "tenant-a",
	}
	vKey := rlsVectorBitmapKey{
		collectionName:        "docs",
		collectionIncarnation: 1,
		indexName:             "idx",
		packManifestGen:       5,
		policyGeneration:      cache.PolicyGeneration("docs"),
		tenantID:              "tenant-a",
	}
	otherKey := rlsTextBitmapKey{
		collectionName:        "other",
		collectionIncarnation: 1,
		indexName:             "idx",
		textRootGeneration:    5,
		policyGeneration:      cache.PolicyGeneration("other"),
		tenantID:              "tenant-a",
	}

	if !cache.PutText(tKey, textSet) {
		t.Fatal("PutText failed")
	}
	if !cache.PutVector(vKey, rlsVectorBitmapEntry{basePackRows: vecSet}) {
		t.Fatal("PutVector failed")
	}
	if !cache.PutText(otherKey, textSet) {
		t.Fatal("PutText other failed")
	}

	gotT, ok := cache.GetText(tKey)
	if !ok || gotT != textSet || gotT.ContainsU32(10) {
		t.Fatalf("text domain leaked or mismatch: ok=%v", ok)
	}
	gotV, ok := cache.GetVector(vKey)
	if !ok || gotV.basePackRows != vecSet || gotV.basePackRows.ContainsU32(1) {
		t.Fatalf("vector domain leaked or mismatch: ok=%v", ok)
	}

	// Single-tenant union must be zero-copy (exact cached pointer).
	if got := UnionOrdinalSets([]*ordinalset.Set{gotT}); got != textSet {
		t.Fatal("single-tenant UnionOrdinalSets copied cached set")
	}
	// Multi-tenant union must not mutate inputs.
	merged := UnionOrdinalSets([]*ordinalset.Set{textSet, vecSet})
	if merged.Count() != 5 || textSet.Count() != 3 || vecSet.Count() != 2 {
		t.Fatalf("multi-tenant union mismatch: merged=%d text=%d vec=%d", merged.Count(), textSet.Count(), vecSet.Count())
	}

	// Policy invalidation bumps epoch, evicts only "docs", and rejects stale puts.
	cache.InvalidateCollection("docs")
	if cache.PolicyGeneration("docs") != 1 {
		t.Fatalf("policy gen=%d want 1", cache.PolicyGeneration("docs"))
	}
	if _, ok := cache.GetText(tKey); ok {
		t.Fatal("stale text entry survived InvalidateCollection")
	}
	if _, ok := cache.GetVector(vKey); ok {
		t.Fatal("stale vector entry survived InvalidateCollection")
	}
	if _, ok := cache.GetText(otherKey); !ok {
		t.Fatal("unrelated collection evicted by InvalidateCollection")
	}
	if cache.PutText(tKey, textSet) {
		t.Fatal("stale policyGeneration put was accepted")
	}
	cache.Purge()
	if cache.Len() != 0 || cache.Bytes() != 0 {
		t.Fatalf("Purge left len=%d bytes=%d", cache.Len(), cache.Bytes())
	}
	if cache.entries != nil || cache.order != nil || cache.orderHead != 0 {
		t.Fatalf("Purge must nil entries/order and reset orderHead: entriesNil=%v orderNil=%v head=%d",
			cache.entries == nil, cache.order == nil, cache.orderHead)
	}
	if cache.PolicyGeneration("docs") != 1 {
		t.Fatalf("Purge must preserve policyEpochs: got %d want 1", cache.PolicyGeneration("docs"))
	}

	// Emptying via InvalidateCollection also nils entries/order while preserving policyEpochs.
	otherKey.policyGeneration = cache.PolicyGeneration("other")
	if !cache.PutText(otherKey, textSet) {
		t.Fatal("PutText otherKey failed")
	}
	cache.InvalidateCollection("other")
	if cache.entries != nil || cache.order != nil || cache.orderHead != 0 {
		t.Fatalf("emptying InvalidateCollection must nil entries/order: entriesNil=%v orderNil=%v head=%d",
			cache.entries == nil, cache.order == nil, cache.orderHead)
	}
	if cache.PolicyGeneration("other") != 1 {
		t.Fatalf("InvalidateCollection epoch mismatch: got %d want 1", cache.PolicyGeneration("other"))
	}

	// Byte accounting includes both external rlsCacheKey copies (map key + FIFO order slot).
	wantTextBytes := uint64(unsafe.Sizeof(rlsCachedEntry{})) +
		2*uint64(unsafe.Sizeof(rlsCacheKey{})) +
		uint64(len(tKey.collectionName)+len(tKey.indexName)+len(tKey.tenantID)) +
		rlsOrdinalSetBytes(textSet)
	if got := rlsTextEntryBytes(tKey, textSet); got != wantTextBytes {
		t.Fatalf("rlsTextEntryBytes=%d want %d", got, wantTextBytes)
	}
	wantVecBytes := uint64(unsafe.Sizeof(rlsCachedEntry{})) +
		2*uint64(unsafe.Sizeof(rlsCacheKey{})) +
		uint64(len(vKey.collectionName)+len(vKey.indexName)+len(vKey.tenantID)) +
		rlsOrdinalSetBytes(vecSet)
	vKey.policyGeneration = cache.PolicyGeneration("docs")
	if !cache.PutVector(vKey, rlsVectorBitmapEntry{basePackRows: vecSet}) {
		t.Fatal("PutVector check failed")
	}
	if got := cache.Bytes(); got != wantVecBytes {
		t.Fatalf("vector cached bytes=%d want %d", got, wantVecBytes)
	}
}

func TestRLSBitmapCache_ByteCapAndConcurrency(t *testing.T) {
	s1, err := ordinalset.FromSortedU32([]uint32{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	k1 := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: "t1"}
	k2 := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: "t2"}
	entryBytes := rlsTextEntryBytes(k1, s1)

	cache := rlsTenantBitmapCache{maxBytes: entryBytes}
	if !cache.PutText(k1, s1) {
		t.Fatal("PutText k1 failed")
	}
	if !cache.PutText(k2, s1) {
		t.Fatal("PutText k2 failed")
	}
	if _, ok := cache.GetText(k1); ok {
		t.Fatal("expected k1 evicted by byte cap")
	}
	if _, ok := cache.GetText(k2); !ok {
		t.Fatal("expected k2 retained")
	}

	// Oversized entry rejected cleanly without evicting k2.
	bigOrds := make([]uint32, 200)
	for i := range bigOrds {
		bigOrds[i] = uint32(i * 100)
	}
	bigSet, err := ordinalset.FromSortedU32(bigOrds)
	if err != nil {
		t.Fatal(err)
	}
	kBig := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: "big"}
	if cache.PutText(kBig, bigSet) {
		t.Fatal("oversized entry should have been rejected")
	}
	if _, ok := cache.GetText(k2); !ok {
		t.Fatal("oversized rejection evicted existing k2")
	}

	// Concurrent read/put/purge race check.
	var rc rlsTenantBitmapCache
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				k := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: fmt.Sprintf("t-%d-%d", id, i%8)}
				rc.PutText(k, s1)
				if got, ok := rc.GetText(k); ok {
					_ = got.ContainsU32(2)
				}
				if i%16 == 0 {
					rc.Purge()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestRLSBitmapCache_ManagerPurgeReadCaches(t *testing.T) {
	mgr := &CollectionManager{}
	if mgr.HasRetainedReadCaches() {
		t.Fatal("empty manager reported retained read caches")
	}
	s, err := ordinalset.FromSortedU32([]uint32{5, 9})
	if err != nil {
		t.Fatal(err)
	}
	k := rlsTextBitmapKey{collectionName: "docs", indexName: "lex", tenantID: "t1"}
	if !mgr.rlsBitmapCache.PutText(k, s) {
		t.Fatal("PutText failed")
	}
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true with cached RLS bitmap")
	}
	mgr.PurgeReadCaches()
	if mgr.rlsBitmapCache.Len() != 0 || mgr.HasRetainedReadCaches() {
		t.Fatal("expected PurgeReadCaches() to clear RLS bitmap cache")
	}
}

func TestRLSBitmapCache_CompactsVectorDeltaAndAmortizesFIFO(t *testing.T) {
	s, err := ordinalset.FromSortedU32([]uint32{1})
	if err != nil {
		t.Fatal(err)
	}
	// Duplicate-heavy NewSortedDocIDSet + oversized backing buffer per ID.
	bigBuf := make([]byte, 4096)
	copy(bigBuf, "doc-a")
	raw := make([][]byte, 0, 128)
	for i := 0; i < 64; i++ {
		raw = append(raw, bigBuf[:5])
	}
	dupSet := NewSortedDocIDSet(raw)
	if len(dupSet.IDs) != 1 || cap(dupSet.IDs) <= 1 || cap(dupSet.IDs[0]) <= len(dupSet.IDs[0]) {
		t.Fatalf("expected oversized backing on dupSet: len=%d cap=%d idCap=%d", len(dupSet.IDs), cap(dupSet.IDs), cap(dupSet.IDs[0]))
	}
	var cache rlsTenantBitmapCache
	vk := rlsVectorBitmapKey{collectionName: "docs", indexName: "vec", tenantID: "t1"}
	if !cache.PutVector(vk, rlsVectorBitmapEntry{basePackRows: s, onlineDeltaDocIDs: dupSet}) {
		t.Fatal("PutVector failed")
	}
	got, ok := cache.GetVector(vk)
	if !ok || len(got.onlineDeltaDocIDs.IDs) != 1 {
		t.Fatalf("GetVector ok=%v len=%d", ok, len(got.onlineDeltaDocIDs.IDs))
	}
	if cap(got.onlineDeltaDocIDs.IDs) != 1 || cap(got.onlineDeltaDocIDs.IDs[0]) != 5 {
		t.Fatalf("expected compacted storage: sliceCap=%d idCap=%d", cap(got.onlineDeltaDocIDs.IDs), cap(got.onlineDeltaDocIDs.IDs[0]))
	}
	if string(got.onlineDeltaDocIDs.IDs[0]) != "doc-a" {
		t.Fatalf("got ID %q want doc-a", got.onlineDeltaDocIDs.IDs[0])
	}

	// Steady-capacity FIFO eviction should advance orderHead and compact amortized.
	k0 := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: "t-000"}
	unit := rlsTextEntryBytes(k0, s)
	fifo := rlsTenantBitmapCache{maxBytes: unit * 80}
	for i := 0; i < 120; i++ {
		k := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: fmt.Sprintf("t-%03d", i)}
		if !fifo.PutText(k, s) {
			t.Fatalf("PutText %d failed", i)
		}
	}
	if fifo.Len() != 80 {
		t.Fatalf("fifo.Len()=%d want 80", fifo.Len())
	}
	if fifo.orderHead != 40 {
		t.Fatalf("fifo.orderHead=%d want 40 (no premature shift)", fifo.orderHead)
	}
	// Evict 24 more to trigger amortized compaction (head 64, len 144 -> 80? Wait: 64*2 < 144; 80 more compacts cleanly).
	for i := 120; i < 200; i++ {
		k := rlsTextBitmapKey{collectionName: "c", indexName: "i", tenantID: fmt.Sprintf("t-%03d", i)}
		fifo.PutText(k, s)
	}
	if fifo.Len() != 80 || fifo.orderHead >= 80 {
		t.Fatalf("unexpected fifo post-compaction: len=%d head=%d", fifo.Len(), fifo.orderHead)
	}
}

func BenchmarkRLSBitmapCache_Lookup(b *testing.B) {
	var cache rlsTenantBitmapCache
	sets := make([]*ordinalset.Set, 4)
	keys := make([]rlsTextBitmapKey, 4)
	for i := range sets {
		ords := make([]uint32, 256)
		for j := range ords {
			ords[j] = uint32(i*1000 + j*3)
		}
		s, err := ordinalset.FromSortedU32(ords)
		if err != nil {
			b.Fatal(err)
		}
		sets[i] = s
		keys[i] = rlsTextBitmapKey{collectionName: "docs", indexName: "lex", tenantID: fmt.Sprintf("t%d", i)}
		cache.PutText(keys[i], s)
	}
	b.Run("SingleTenantHit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s, ok := cache.GetText(keys[0])
			if !ok || !s.ContainsU32(30) {
				b.Fatal("miss")
			}
		}
	})
	b.Run("FourTenantUnion", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			u := UnionOrdinalSets(sets)
			if u.Count() != 1024 {
				b.Fatalf("count=%d", u.Count())
			}
		}
	})
}
