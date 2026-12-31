package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func buildMultiBlockTextV2PoolTestDB(t *testing.T, docsN int, extraUpdates int) (*backenddb.DB, func() error) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"f0":"shared_alpha shared_beta","f1":"shared_alpha term_%03d","f2":"shared_beta","f3":"shared_alpha shared_beta"}`, i%40))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = cleanup()
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields: []TextIndexField{
			{Field: "f0"}, {Field: "f1"}, {Field: "f2"}, {Field: "f3"},
		},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		_ = cleanup()
		t.Fatalf("CreateTextIndex: %v", err)
	}
	for i := 0; i < extraUpdates; i++ {
		if _, err := col.Insert(
			[]byte(fmt.Sprintf("doc-extra-%02d", i)),
			[]byte(`{"f0":"shared_alpha shared_beta","f1":"shared_alpha","f2":"shared_beta","f3":"shared_alpha"}`),
		); err != nil {
			_ = cleanup()
			t.Fatalf("Insert extra(%d): %v", i, err)
		}
	}
	return d, cleanup
}

func TestTextV2RewriteTermPool_SteadyStateReuseAndSingleBlockLazyMap(t *testing.T) {
	textV2PostingRewriteTermPool.drain()
	defer textV2PostingRewriteTermPool.drain()

	// 1. Single-block-only corpus must leave liveByOrd == nil (lazy init).
	optsSingle := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	optsSingle.DisableBackgroundPrune = true
	optsSingle.BackgroundCheckpointInterval = -1
	optsSingle.BackgroundCheckpointIdleDuration = -1
	dSingle, cleanupSingle, err := treedb.OpenBackendWithCachedLeafLog(optsSingle)
	if err != nil {
		t.Fatalf("open single-block db: %v", err)
	}
	defer func() { _ = cleanupSingle() }()
	mgrSingle := NewCollectionManager(dSingle)
	if _, err := mgrSingle.CreateCollection(&CollectionMeta{Name: "single"}); err != nil {
		t.Fatalf("CreateCollection(single): %v", err)
	}
	colSingle, err := mgrSingle.OpenCollection("single")
	if err != nil {
		t.Fatalf("OpenCollection(single): %v", err)
	}
	if _, err := colSingle.Insert([]byte("d1"), []byte(`{"f0":"solo_term"}`)); err != nil {
		t.Fatalf("Insert(single): %v", err)
	}
	defSingle := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "f0"}},
	}
	if _, _, err := colSingle.CreateTextIndex(defSingle); err != nil {
		t.Fatalf("CreateTextIndex(single): %v", err)
	}

	snapSingle := dSingle.AcquireSnapshot()
	if snapSingle == nil {
		t.Fatal("single snapshot nil")
	}
	defer func() { _ = snapSingle.Close() }()
	catSingle, err := loadCollectionCatalog(snapSingle, "single")
	if err != nil || catSingle == nil {
		t.Fatalf("loadCollectionCatalog(single): cat=%v err=%v", catSingle, err)
	}
	idxSingle, ok := findTextIndex(catSingle.meta.TextIndexes, "lexical")
	if !ok {
		t.Fatal("missing single lexical index")
	}
	planSingle, err := buildTextV2RewritePlan(context.Background(), snapSingle, catSingle, idxSingle, TextIndexRewriteOptions{Force: true}, nil)
	if err != nil {
		t.Fatalf("buildTextV2RewritePlan(single): %v", err)
	}
	resetTextV2RewritePlanTables(planSingle)

	gotSingle := textV2PostingRewriteTermPool.get()
	if gotSingle.liveByOrd != nil {
		t.Fatalf("expected single-block scan to leave liveByOrd == nil, got non-nil map")
	}
	if cap(gotSingle.entries) == 0 || cap(gotSingle.decodeScratch) == 0 {
		t.Fatalf("expected single-block scan to retain entries/decodeScratch, got cap(entries)=%d cap(decodeScratch)=%d",
			cap(gotSingle.entries), cap(gotSingle.decodeScratch))
	}
	textV2PostingRewriteTermPool.put(gotSingle)

	// 2. Repeated multi-block multi-field passes reuse the exact same pooled
	//    *textV2PostingRewriteTerm pointer and all backing arrays with zero stale pointers.
	textV2PostingRewriteTermPool.drain()
	dMulti, cleanupMulti := buildMultiBlockTextV2PoolTestDB(t, 240, 8)
	defer func() { _ = cleanupMulti() }()

	pbRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")
	var firstPtr, secondPtr *textV2PostingRewriteTerm
	var firstEntriesData, secondEntriesData uintptr
	var firstFreqSlabData, secondFreqSlabData uintptr
	var firstKeySlabData, secondKeySlabData uintptr
	var firstDecodeData, secondDecodeData uintptr

	runPass := func(pass int) {
		withTextCatalog(t, dMulti, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			err := scanTextV2PostingRewriteTerms(snap, catalog, pbRoot, nil, func(term *textV2PostingRewriteTerm) error {
				if term.term == "shared_alpha" {
					if term.oldBlocks < 2 || len(term.entries) < 240 {
						t.Fatalf("pass %d: unexpected shared_alpha shape blocks=%d entries=%d", pass, term.oldBlocks, len(term.entries))
					}
					if pass == 1 {
						firstPtr = term
						firstEntriesData = uintptr(unsafe.Pointer(unsafe.SliceData(term.entries)))
						firstFreqSlabData = uintptr(unsafe.Pointer(unsafe.SliceData(term.freqSlab)))
						firstKeySlabData = uintptr(unsafe.Pointer(unsafe.SliceData(term.keySlab)))
					} else {
						secondPtr = term
						secondEntriesData = uintptr(unsafe.Pointer(unsafe.SliceData(term.entries)))
						secondFreqSlabData = uintptr(unsafe.Pointer(unsafe.SliceData(term.freqSlab)))
						secondKeySlabData = uintptr(unsafe.Pointer(unsafe.SliceData(term.keySlab)))
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("pass %d scanTextV2PostingRewriteTerms: %v", pass, err)
			}
		})
	}

	runPass(1)
	if count, totalBytes := textV2PostingRewriteTermPool.stats(); count != 1 || totalBytes <= 0 {
		t.Fatalf("expected 1 pooled term after pass 1, got count=%d totalBytes=%d", count, totalBytes)
	}
	peek1 := textV2PostingRewriteTermPool.get()
	firstDecodeData = uintptr(unsafe.Pointer(unsafe.SliceData(peek1.decodeScratch)))
	textV2PostingRewriteTermPool.put(peek1)
	runPass(2)
	peek2 := textV2PostingRewriteTermPool.get()
	secondDecodeData = uintptr(unsafe.Pointer(unsafe.SliceData(peek2.decodeScratch)))
	textV2PostingRewriteTermPool.put(peek2)

	if firstPtr == nil || secondPtr != firstPtr {
		t.Fatalf("expected identical pooled *textV2PostingRewriteTerm pointer across passes: pass1=%p pass2=%p", firstPtr, secondPtr)
	}
	if firstEntriesData == 0 || secondEntriesData != firstEntriesData {
		t.Fatalf("expected entries backing array reuse: pass1=%x pass2=%x", firstEntriesData, secondEntriesData)
	}
	if firstFreqSlabData == 0 || secondFreqSlabData != firstFreqSlabData {
		t.Fatalf("expected freqSlab backing array reuse: pass1=%x pass2=%x", firstFreqSlabData, secondFreqSlabData)
	}
	if firstKeySlabData == 0 || secondKeySlabData != firstKeySlabData {
		t.Fatalf("expected keySlab backing array reuse: pass1=%x pass2=%x", firstKeySlabData, secondKeySlabData)
	}
	if firstDecodeData == 0 || secondDecodeData != firstDecodeData {
		t.Fatalf("expected decodeScratch backing array reuse: pass1=%x pass2=%x", firstDecodeData, secondDecodeData)
	}

	// Verify re-acquired item has zero stale pointers across full capacity.
	got := textV2PostingRewriteTermPool.get()
	defer textV2PostingRewriteTermPool.put(got)
	if got != firstPtr {
		t.Fatalf("re-acquired term mismatch: got=%p want=%p", got, firstPtr)
	}
	for i, k := range got.oldKeys[:cap(got.oldKeys)] {
		if k != nil {
			t.Fatalf("stale oldKeys[%d] pointer retained in pool", i)
		}
	}
	for i, e := range got.entries[:cap(got.entries)] {
		if e.FieldFrequencies != nil {
			t.Fatalf("stale entries[%d].FieldFrequencies pointer retained in pool", i)
		}
	}
	for i, e := range got.live[:cap(got.live)] {
		if e.FieldFrequencies != nil {
			t.Fatalf("stale live[%d].FieldFrequencies pointer retained in pool", i)
		}
	}
}

func TestTextV2RewriteTermPool_MidLoopBudgetAbortClearsLiveTail(t *testing.T) {
	d, cleanup := buildMultiBlockTextV2PoolTestDB(t, 40, 4)
	defer func() { _ = cleanup() }()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil || catalog == nil {
		t.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		t.Fatal("missing lexical index")
	}
	searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
	if err != nil {
		t.Fatalf("newTextV2SearchContext: %v", err)
	}
	cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
	if err != nil {
		t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
	}
	defer cache.close()

	pbRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")
	var targetTerm *textV2PostingRewriteTerm
	err = scanTextV2PostingRewriteTerms(snap, catalog, pbRoot, nil, func(term *textV2PostingRewriteTerm) error {
		if term.term != "shared_alpha" {
			return nil
		}
		// Copy term contents into a standalone struct so we can drive
		// processRewriteTerm directly with a deterministic mid-loop budget abort.
		clone := &textV2PostingRewriteTerm{
			term:                  term.term,
			rawTermPrefix:         append([]byte(nil), term.rawTermPrefix...),
			oldKeys:               append([][]byte(nil), term.oldKeys...),
			keySpans:              append([]textV2RewriteSpan(nil), term.keySpans...),
			keySlab:               append([]byte(nil), term.keySlab...),
			entries:               append([]textV2PostingBlockEntry(nil), term.entries...),
			freqSpans:             append([]textV2RewriteSpan(nil), term.freqSpans...),
			freqSlab:              append([]uint32(nil), term.freqSlab...),
			postings:              term.postings,
			oldBlocks:             term.oldBlocks,
			oldSealedBlocks:       term.oldSealedBlocks,
			oldMicroBlocks:        term.oldMicroBlocks,
			oldDeltaBlocks:        term.oldDeltaBlocks,
			nonSealed:             term.nonSealed,
			firstBlockRawBytes:    term.firstBlockRawBytes,
			firstBlockHasChecksum: term.firstBlockHasChecksum,
		}
		clone.bindSlabs()
		targetTerm = clone
		return nil
	})
	if err != nil {
		t.Fatalf("scanTextV2PostingRewriteTerms: %v", err)
	}
	if targetTerm == nil || targetTerm.oldBlocks < 2 || len(targetTerm.entries) < 10 {
		t.Fatalf("unexpected targetTerm: %+v", targetTerm)
	}

	// Pre-allocate term.live with capacity > 5 so mid-loop append writes directly
	// into term.live's backing array, then abort after 3 entries in the liveByOrd loop.
	targetTerm.live = make([]textV2PostingBlockEntry, 0, len(targetTerm.entries))
	// checkBudget is called:
	//   1 time at top of processRewriteTerm,
	//   len(targetTerm.entries) times inside filterCurrentEntries,
	//   then once per iteration in the multi-block liveByOrd loop.
	abortAt := 1 + len(targetTerm.entries) + 4 // allow 3 appends into live, abort on 4th
	calls := 0
	checkBudget := func() error {
		calls++
		if calls >= abortAt {
			return errTextV2RewriteBudgetExhausted
		}
		return nil
	}

	plan := &textV2RewritePlan{}
	err = plan.processRewriteTerm(snap, catalog, idxDef, searchCtx, searchCtx.status, cache, targetTerm, textV2TermStatsValue{}, 128, true, checkBudget)
	if !errors.Is(err, errTextV2RewriteBudgetExhausted) {
		t.Fatalf("expected errTextV2RewriteBudgetExhausted, got %v", err)
	}
	if len(targetTerm.live) != 3 {
		t.Fatalf("expected processRewriteTerm to write back term.live len=3 on mid-loop abort, got len=%d", len(targetTerm.live))
	}

	var localPool textV2PostingRewriteTermFreelist
	if !localPool.put(targetTerm) {
		t.Fatal("expected localPool.put(targetTerm) to retain non-empty term")
	}
	got := localPool.get()
	if got != targetTerm {
		t.Fatalf("expected localPool.get() to return targetTerm")
	}
	for i, e := range got.live[:cap(got.live)] {
		if e.FieldFrequencies != nil {
			t.Fatalf("mid-loop abort left stale live[%d].FieldFrequencies pointer after pool prepare", i)
		}
	}
}

func TestTextV2RewriteTermPool_EmptyShellRejected(t *testing.T) {
	var pool textV2PostingRewriteTermFreelist

	// Put a warm entry first.
	warm := &textV2PostingRewriteTerm{
		entries: make([]textV2PostingBlockEntry, 0, 128),
	}
	if !pool.put(warm) {
		t.Fatal("expected warm term to enter pool")
	}
	warmCount, warmBytes := pool.stats()
	if warmCount != 1 || warmBytes <= 0 {
		t.Fatalf("unexpected warm stats: count=%d bytes=%d", warmCount, warmBytes)
	}

	// Nil and empty shells must be rejected and must NOT evict or displace warm LIFO top.
	if pool.put(nil) {
		t.Fatal("expected put(nil) to return false")
	}
	if pool.put(&textV2PostingRewriteTerm{}) {
		t.Fatal("expected empty shell to be rejected")
	}
	if pool.put(&textV2PostingRewriteTerm{liveByOrd: make(map[uint64]textV2PostingBlockEntry)}) {
		t.Fatal("expected zero-high-water empty-map shell to be rejected")
	}
	// Term whose only buffer exceeds per-field cap becomes 0-byte shell -> rejected.
	oversizedOnly := &textV2PostingRewriteTerm{
		entries: make([]textV2PostingBlockEntry, 0, textV2PostingRewriteTermMaxEntriesCap+1),
	}
	if pool.put(oversizedOnly) {
		t.Fatal("expected term with all buffers dropped to be rejected")
	}

	gotCount, gotBytes := pool.stats()
	if gotCount != warmCount || gotBytes != warmBytes {
		t.Fatalf("rejected shells mutated pool stats: got (%d,%d) want (%d,%d)", gotCount, gotBytes, warmCount, warmBytes)
	}
	if popped := pool.get(); popped != warm {
		t.Fatalf("expected warm term to remain at LIFO top, got=%p want=%p", popped, warm)
	}

	// Empty posting root scan must not push a 0-byte shell into the global pool.
	textV2PostingRewriteTermPool.drain()
	defer textV2PostingRewriteTermPool.drain()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open empty db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "empty"}); err != nil {
		t.Fatalf("CreateCollection(empty): %v", err)
	}
	col, err := mgr.OpenCollection("empty")
	if err != nil {
		t.Fatalf("OpenCollection(empty): %v", err)
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "f0"}},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex(empty): %v", err)
	}
	pbRoot := collectionTextV2PostingBlocksRootName("empty", "lexical")
	withTextCatalog(t, d, "empty", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		if err := scanTextV2PostingRewriteTerms(snap, catalog, pbRoot, nil, func(*textV2PostingRewriteTerm) error {
			t.Fatal("unexpected callback on empty posting root")
			return nil
		}); err != nil {
			t.Fatalf("scanTextV2PostingRewriteTerms(empty): %v", err)
		}
	})
	if c, b := textV2PostingRewriteTermPool.stats(); c != 0 || b != 0 {
		t.Fatalf("empty root scan pushed shell into pool: count=%d bytes=%d", c, b)
	}
}

func TestTextV2RewriteTermPool_PerFieldCapsDescendingTrimAndFIFOEviction(t *testing.T) {
	// 1. Per-field oversized cap drops each oversized slice independently while preserving healthy slices.
	term := &textV2PostingRewriteTerm{
		entries:       make([]textV2PostingBlockEntry, 0, textV2PostingRewriteTermMaxEntriesCap+1),
		live:          make([]textV2PostingBlockEntry, 0, textV2PostingRewriteTermMaxLiveCap+1),
		freqSpans:     make([]textV2RewriteSpan, 0, textV2PostingRewriteTermMaxFreqSpansCap+1),
		freqSlab:      make([]uint32, 0, textV2PostingRewriteTermMaxFreqSlabCap+1),
		decodeScratch: make([]uint32, 0, textV2PostingRewriteTermMaxDecodeScratchCap+1),
		oldKeys:       make([][]byte, 0, textV2PostingRewriteTermMaxOldKeysCap+1),
		keySpans:      make([]textV2RewriteSpan, 0, textV2PostingRewriteTermMaxKeySpansCap+1),
		keySlab:       make([]byte, 0, 1024), // within cap -> must survive
	}
	itemBytes, ok := term.prepareForPool()
	if !ok || itemBytes != 1024 {
		t.Fatalf("expected only 1024-byte keySlab to survive per-field drops, got ok=%v bytes=%d", ok, itemBytes)
	}
	if term.entries != nil || term.live != nil || term.freqSpans != nil || term.freqSlab != nil ||
		term.decodeScratch != nil || term.oldKeys != nil || term.keySpans != nil {
		t.Fatalf("expected all oversized fields to be dropped to nil")
	}
	if cap(term.keySlab) != 1024 {
		t.Fatalf("expected keySlab cap=1024 to survive, got %d", cap(term.keySlab))
	}

	// Oversized keySlab dropped while healthy keySpans survives.
	termKeySlab := &textV2PostingRewriteTerm{
		keySlab:  make([]byte, 0, textV2PostingRewriteTermMaxKeySlabCap+1),
		keySpans: make([]textV2RewriteSpan, 0, 16),
	}
	itemBytes, ok = termKeySlab.prepareForPool()
	if !ok || termKeySlab.keySlab != nil || cap(termKeySlab.keySpans) != 16 || itemBytes != 16*int(unsafe.Sizeof(textV2RewriteSpan{})) {
		t.Fatalf("unexpected oversized keySlab drop result: ok=%v bytes=%d keySlab=%v keySpansCap=%d",
			ok, itemBytes, termKeySlab.keySlab == nil, cap(termKeySlab.keySpans))
	}

	// 2. MaxItemBytes (4 MiB) fixed descending-size trim:
	//    Populate all 9 fields at their per-field maximums (~8.41 MiB > 4 MiB).
	//    Descending trim must drop liveByOrd (and zero liveByOrdHighWater &
	//    liveByOrdUnderuseRuns), then drop live, leaving entries..keySpans <= 4 MiB.
	maxed := &textV2PostingRewriteTerm{
		liveByOrd:             make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater:    textV2PostingRewriteTermMaxLiveByOrdHighWater,
		scanMaxLiveByOrd:      textV2PostingRewriteTermMaxLiveByOrdHighWater,
		liveByOrdUnderuseRuns: 2,
		live:                  make([]textV2PostingBlockEntry, 0, textV2PostingRewriteTermMaxLiveCap),
		entries:               make([]textV2PostingBlockEntry, 0, textV2PostingRewriteTermMaxEntriesCap),
		freqSpans:             make([]textV2RewriteSpan, 0, textV2PostingRewriteTermMaxFreqSpansCap),
		freqSlab:              make([]uint32, 0, textV2PostingRewriteTermMaxFreqSlabCap),
		decodeScratch:         make([]uint32, 0, textV2PostingRewriteTermMaxDecodeScratchCap),
		keySlab:               make([]byte, 0, textV2PostingRewriteTermMaxKeySlabCap),
		oldKeys:               make([][]byte, 0, textV2PostingRewriteTermMaxOldKeysCap),
		keySpans:              make([]textV2RewriteSpan, 0, textV2PostingRewriteTermMaxKeySpansCap),
	}
	liveByOrdBytes := maxed.liveByOrdHighWater * textV2PostingRewriteTermLiveByOrdBytesPerEntry
	withoutLiveByOrdBytes := maxed.retainedBytes() - liveByOrdBytes
	wantLiveDropped := withoutLiveByOrdBytes > textV2PostingRewriteTermPoolMaxItemBytes

	trimmedBytes, ok := maxed.prepareForPool()
	if !ok {
		t.Fatal("expected descending-size trim to keep remaining buffers within 4 MiB")
	}
	if trimmedBytes <= 0 || trimmedBytes > textV2PostingRewriteTermPoolMaxItemBytes {
		t.Fatalf("trimmedBytes=%d out of (0, %d]", trimmedBytes, textV2PostingRewriteTermPoolMaxItemBytes)
	}
	if trimmedBytes != maxed.retainedBytes() {
		t.Fatalf("trimmedBytes=%d != retainedBytes()=%d", trimmedBytes, maxed.retainedBytes())
	}
	if maxed.liveByOrd != nil || maxed.liveByOrdHighWater != 0 || maxed.liveByOrdUnderuseRuns != 0 {
		t.Fatalf("expected liveByOrd + counters zeroed on trim, got map=%v hw=%d underuse=%d",
			maxed.liveByOrd != nil, maxed.liveByOrdHighWater, maxed.liveByOrdUnderuseRuns)
	}
	if wantLiveDropped {
		if maxed.live != nil {
			t.Fatalf("expected live to be dropped second in descending trim (withoutLiveByOrdBytes=%d > %d)",
				withoutLiveByOrdBytes, textV2PostingRewriteTermPoolMaxItemBytes)
		}
	} else if maxed.live == nil {
		t.Fatalf("expected live to remain retained when withoutLiveByOrdBytes=%d <= %d",
			withoutLiveByOrdBytes, textV2PostingRewriteTermPoolMaxItemBytes)
	}
	if maxed.entries == nil || maxed.freqSpans == nil || maxed.freqSlab == nil ||
		maxed.decodeScratch == nil || maxed.keySlab == nil || maxed.oldKeys == nil || maxed.keySpans == nil {
		t.Fatalf("expected entries..keySpans to remain retained once total <= 4 MiB")
	}

	// 3. MaxItems (16) FIFO eviction + LIFO get order.
	var countPool textV2PostingRewriteTermFreelist
	pushed := make([]*textV2PostingRewriteTerm, 20)
	for i := range pushed {
		pushed[i] = &textV2PostingRewriteTerm{
			keySlab: make([]byte, 0, 1024),
		}
		if !countPool.put(pushed[i]) {
			t.Fatalf("put(%d) failed", i)
		}
	}
	if count, totalBytes := countPool.stats(); count != textV2PostingRewriteTermPoolMaxItems || totalBytes != textV2PostingRewriteTermPoolMaxItems*1024 {
		t.Fatalf("countPool stats = (%d, %d), want (%d, %d)",
			count, totalBytes, textV2PostingRewriteTermPoolMaxItems, textV2PostingRewriteTermPoolMaxItems*1024)
	}
	for i := 19; i >= 4; i-- {
		got := countPool.get()
		if got != pushed[i] {
			t.Fatalf("LIFO pop expected pushed[%d]=%p, got=%p", i, pushed[i], got)
		}
	}
	if count, totalBytes := countPool.stats(); count != 0 || totalBytes != 0 {
		t.Fatalf("expected empty countPool after popping all, got (%d, %d)", count, totalBytes)
	}

	// 4. MaxTotalBytes (16 MiB) FIFO eviction.
	var bytePool textV2PostingRewriteTermFreelist
	// Each term retains ~3.5 MiB (liveByOrd hw=28672 -> 3.5 MiB <= 4 MiB MaxItemBytes).
	const hw35MiB = (3584 << 10) / textV2PostingRewriteTermLiveByOrdBytesPerEntry
	bigTerms := make([]*textV2PostingRewriteTerm, 6)
	for i := range bigTerms {
		bigTerms[i] = &textV2PostingRewriteTerm{
			liveByOrd:          make(map[uint64]textV2PostingBlockEntry),
			liveByOrdHighWater: hw35MiB,
			scanMaxLiveByOrd:   hw35MiB,
		}
		if !bytePool.put(bigTerms[i]) {
			t.Fatalf("bytePool.put(%d) failed", i)
		}
		c, b := bytePool.stats()
		if b > textV2PostingRewriteTermPoolMaxTotalBytes {
			t.Fatalf("after put(%d): totalBytes=%d exceeds MaxTotalBytes=%d (count=%d)",
				i, b, textV2PostingRewriteTermPoolMaxTotalBytes, c)
		}
	}
	// 4 * 3.5 MiB = 14 MiB <= 16 MiB; 5th would be 17.5 MiB -> oldest 2 evicted, retaining bigTerms[2..5].
	if c, b := bytePool.stats(); c != 4 || b != 4*(hw35MiB*textV2PostingRewriteTermLiveByOrdBytesPerEntry) {
		t.Fatalf("unexpected bytePool stats: count=%d totalBytes=%d", c, b)
	}
	for i := 5; i >= 2; i-- {
		if got := bytePool.get(); got != bigTerms[i] {
			t.Fatalf("bytePool LIFO pop expected bigTerms[%d]=%p, got=%p", i, bigTerms[i], got)
		}
	}
	if c, b := bytePool.stats(); c != 0 || b != 0 {
		t.Fatalf("expected bytePool empty after pops, got (%d, %d)", c, b)
	}
}

func TestTextV2RewriteTermPool_LiveByOrdHysteresis(t *testing.T) {
	// 1. 1-3 interleaved small/single-block scans preserve liveByOrd;
	//    a large scan resets the streak; 4th consecutive underused scan drops it.
	term := &textV2PostingRewriteTerm{
		liveByOrd:          make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater: 2048,
		keySlab:            make([]byte, 0, 512),
	}
	for pass := 1; pass <= 3; pass++ {
		term.scanMaxLiveByOrd = 100 // 100*4 < 2048 -> underused
		if _, ok := term.prepareForPool(); !ok {
			t.Fatalf("pass %d: prepareForPool unexpectedly rejected", pass)
		}
		if term.liveByOrd == nil {
			t.Fatalf("pass %d: liveByOrd dropped too early (underuse streak=%d)", pass, term.liveByOrdUnderuseRuns)
		}
		if term.liveByOrdUnderuseRuns != pass {
			t.Fatalf("pass %d: liveByOrdUnderuseRuns=%d, want %d", pass, term.liveByOrdUnderuseRuns, pass)
		}
	}
	// Interleaved large scan resets streak to 0.
	term.scanMaxLiveByOrd = 600 // 600*4 >= 2048 -> active use
	if _, ok := term.prepareForPool(); !ok {
		t.Fatal("large scan pass: prepareForPool unexpectedly rejected")
	}
	if term.liveByOrd == nil || term.liveByOrdUnderuseRuns != 0 || term.liveByOrdHighWater != 2048 {
		t.Fatalf("large scan pass did not reset streak cleanly: map=%v underuse=%d hw=%d",
			term.liveByOrd != nil, term.liveByOrdUnderuseRuns, term.liveByOrdHighWater)
	}
	// 4 consecutive single-block/empty scans (scanMaxLiveByOrd == 0) drop liveByOrd on pass 4.
	for pass := 1; pass <= textV2PostingRewriteTermPoolLiveByOrdUnderuseStreak; pass++ {
		term.scanMaxLiveByOrd = 0
		if _, ok := term.prepareForPool(); !ok {
			t.Fatalf("underuse pass %d: prepareForPool unexpectedly rejected", pass)
		}
		if pass < textV2PostingRewriteTermPoolLiveByOrdUnderuseStreak {
			if term.liveByOrd == nil || term.liveByOrdUnderuseRuns != pass {
				t.Fatalf("underuse pass %d: expected liveByOrd retained with streak=%d, got map=%v streak=%d",
					pass, pass, term.liveByOrd != nil, term.liveByOrdUnderuseRuns)
			}
		} else {
			if term.liveByOrd != nil || term.liveByOrdHighWater != 0 || term.liveByOrdUnderuseRuns != 0 {
				t.Fatalf("underuse pass %d: expected liveByOrd dropped and counters zeroed, got map=%v hw=%d streak=%d",
					pass, term.liveByOrd != nil, term.liveByOrdHighWater, term.liveByOrdUnderuseRuns)
			}
		}
	}

	// 2. High-water > 32768 drops immediately on pass 1 even if actively used.
	oversized := &textV2PostingRewriteTerm{
		liveByOrd:          make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater: textV2PostingRewriteTermMaxLiveByOrdHighWater + 1,
		scanMaxLiveByOrd:   textV2PostingRewriteTermMaxLiveByOrdHighWater + 1,
		keySlab:            make([]byte, 0, 512),
	}
	if _, ok := oversized.prepareForPool(); !ok {
		t.Fatal("oversized liveByOrd prepareForPool failed")
	}
	if oversized.liveByOrd != nil || oversized.liveByOrdHighWater != 0 || oversized.liveByOrdUnderuseRuns != 0 {
		t.Fatalf("expected hw > 32768 to drop liveByOrd immediately, got map=%v hw=%d streak=%d",
			oversized.liveByOrd != nil, oversized.liveByOrdHighWater, oversized.liveByOrdUnderuseRuns)
	}

	// 3. Small map (hw < 1024) is retained indefinitely without underuse drop.
	small := &textV2PostingRewriteTerm{
		liveByOrd:          make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater: 512,
		keySlab:            make([]byte, 0, 512),
	}
	for pass := 0; pass < 8; pass++ {
		small.scanMaxLiveByOrd = 0
		if _, ok := small.prepareForPool(); !ok {
			t.Fatalf("small map pass %d rejected", pass)
		}
		if small.liveByOrd == nil || small.liveByOrdUnderuseRuns != 0 {
			t.Fatalf("small map (hw<1024) unexpectedly dropped/penalized on pass %d", pass)
		}
	}
}

func TestTextV2RewriteTermPool_ConcurrentStress(t *testing.T) {
	textV2PostingRewriteTermPool.drain()
	defer textV2PostingRewriteTermPool.drain()

	d, cleanup := buildMultiBlockTextV2PoolTestDB(t, 200, 6)
	defer func() { _ = cleanup() }()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil || catalog == nil {
		t.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		t.Fatal("missing lexical index")
	}

	// Capture expected reference stats serially first.
	refPlan, err := buildTextV2RewritePlan(context.Background(), snap, catalog, idxDef, TextIndexRewriteOptions{Force: true}, nil)
	if err != nil {
		t.Fatalf("reference buildTextV2RewritePlan: %v", err)
	}
	wantStats := refPlan.stats
	resetTextV2RewritePlanTables(refPlan)

	const (
		goroutines = 8
		iters      = 12
	)
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			opts := TextIndexRewriteOptions{Force: true}
			for i := 0; i < iters; i++ {
				plan, err := buildTextV2RewritePlan(ctx, snap, catalog, idxDef, opts, nil)
				if err != nil {
					errCh <- err
					return
				}
				got := plan.stats
				resetTextV2RewritePlanTables(plan)
				if got.TermsScanned != wantStats.TermsScanned ||
					got.PostingBlocksRead != wantStats.PostingBlocksRead ||
					got.LivePostingsRetained != wantStats.LivePostingsRetained ||
					got.StalePostingsPurged != wantStats.StalePostingsPurged {
					errCh <- fmt.Errorf("stats mismatch: got=%+v want=%+v", got, wantStats)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent rewrite plan failed: %v", err)
	}
	count, totalBytes := textV2PostingRewriteTermPool.stats()
	if count <= 0 || count > textV2PostingRewriteTermPoolMaxItems || totalBytes <= 0 || totalBytes > textV2PostingRewriteTermPoolMaxTotalBytes {
		t.Fatalf("unexpected post-stress pool stats: count=%d totalBytes=%d", count, totalBytes)
	}
}

func TestTextV2RewriteTermPool_NativeCOWAdmissionAndFallback(t *testing.T) {
	textV2PostingRewriteTermPool.drain()
	defer textV2PostingRewriteTermPool.drain()

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.MemtableMode = "cow_btree"
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxInFlightBytes = 16 << 20
	limits.MaxGenerationBytes = 16 << 20
	limits.MaxTotalBytes = 32 << 20
	limits.MaxRetiredBytes = 32 << 20
	opts.COWMemtableLimits = limits
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	b, err := d.NativeSemanticBackend()
	if err != nil {
		_ = d.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	manager := NewCollectionManager(b)
	cut, err := b.CaptureNativeSemanticState()
	if err != nil {
		_ = manager.Close()
		_ = d.Close()
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	budget := cut.NativeAllocator().(nativeHNSWAdmissionBudget)
	if err := cut.Close(); err != nil {
		_ = manager.Close()
		_ = d.Close()
		t.Fatalf("cut.Close: %v", err)
	}
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Errorf("manager.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Errorf("d.Close: %v", err)
		}
		if s := budget.Stats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Errorf("native budget leaked on close: %+v", s)
		}
	})

	if _, err := manager.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := manager.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := [][]byte{[]byte("doc-0"), []byte("doc-1"), []byte("doc-2"), []byte("doc-3")}
	docs := [][]byte{
		[]byte(`{"body":"alpha shared"}`),
		[]byte(`{"body":"beta shared"}`),
		[]byte(`{"body":"gamma shared"}`),
		[]byte(`{"body":"delta shared"}`),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	read, err := col.nativeJSON.Capture("docs")
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	defer func() {
		if err := read.Close(); err != nil {
			t.Errorf("read.Close: %v", err)
		}
	}()
	if err := b.JoinNativeSemanticCleanup(); err != nil {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}

	wsLease, err := read.engine.allocator.AdmitNativeBytes(0)
	if err != nil {
		t.Fatalf("AdmitNativeBytes(ws): %v", err)
	}
	defer wsLease.Close()
	var wsCharge uint64
	admit := func(n uint64) error {
		n = memtable.COWAllocationCharge(n)
		if n > ^uint64(0)-wsCharge {
			return memtable.ErrCOWCapacity
		}
		if err := wsLease.Resize(wsCharge + n); err != nil {
			return err
		}
		wsCharge += n
		return nil
	}
	catalog, err := newNativeTextCatalog(read, admit)
	if err != nil {
		t.Fatalf("newNativeTextCatalog: %v", err)
	}
	postingRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")

	// Warm lazy native root-reader leases once so COW deltas below isolate the
	// pooled term lease cleanly.
	if err := scanTextV2PostingRewriteTerms(read.capture.Snapshot(), catalog, postingRoot, nil, func(*textV2PostingRewriteTerm) error {
		return nil
	}); err != nil {
		t.Fatalf("warmup scanTextV2PostingRewriteTerms: %v", err)
	}
	textV2PostingRewriteTermPool.drain()

	// 1. With ample COW headroom, scan borrows the pooled term and charges its
	//    retained bytes against the native COW allocator for the duration of the scan.
	const warmHW = 16384 // 16384 * 128 = 2 MiB
	warm := &textV2PostingRewriteTerm{
		liveByOrd:             make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater:    warmHW,
		liveByOrdUnderuseRuns: 1,
		keySlab:               make([]byte, 0, 64<<10),
	}
	warmBytes := warm.retainedBytes()
	if !textV2PostingRewriteTermPool.putPrepared(warm, warmBytes) {
		t.Fatal("putPrepared(warm) failed")
	}
	wantCharge := memtable.COWAllocationCharge(uint64(warmBytes))
	beforeStats := budget.Stats()
	wsChargeBefore := wsCharge
	var sawTerm *textV2PostingRewriteTerm
	var duringReserved uint64
	var duringLeases int
	if err := scanTextV2PostingRewriteTerms(read.capture.Snapshot(), catalog, postingRoot, nil, func(term *textV2PostingRewriteTerm) error {
		if sawTerm == nil {
			sawTerm = term
			s := budget.Stats()
			duringReserved = s.ReservedBytes
			duringLeases = s.ExternalLeases
		}
		return nil
	}); err != nil {
		t.Fatalf("scanTextV2PostingRewriteTerms (admitted): %v", err)
	}
	if sawTerm != warm {
		t.Fatalf("expected scan to borrow warm pooled term: got=%p want=%p", sawTerm, warm)
	}
	if duringLeases < beforeStats.ExternalLeases+1 || duringReserved < beforeStats.ReservedBytes+wantCharge {
		t.Fatalf("expected native COW admission >= %d (+1 lease) during scan, got reserved=%d leases=%d (before reserved=%d leases=%d wantCharge=%d)",
			beforeStats.ReservedBytes+wantCharge, duringReserved, duringLeases, beforeStats.ReservedBytes, beforeStats.ExternalLeases, wantCharge)
	}
	afterStats := budget.Stats()
	wantAfterReserved := beforeStats.ReservedBytes + (wsCharge - wsChargeBefore)
	if afterStats.ExternalLeases != beforeStats.ExternalLeases || afterStats.ReservedBytes != wantAfterReserved {
		t.Fatalf("expected native COW term lease to release after scan: after=(reserved=%d leases=%d) want=(reserved=%d leases=%d)",
			afterStats.ReservedBytes, afterStats.ExternalLeases, wantAfterReserved, beforeStats.ExternalLeases)
	}

	// 2. When native COW headroom is tighter than warm2Bytes, checkout declines
	//    the pooled term, requeues it untouched (without bumping liveByOrdUnderuseRuns),
	//    and falls back cleanly to a fresh scan-local term.
	textV2PostingRewriteTermPool.drain()
	warm2 := &textV2PostingRewriteTerm{
		liveByOrd:             make(map[uint64]textV2PostingBlockEntry),
		liveByOrdHighWater:    warmHW,
		liveByOrdUnderuseRuns: 1,
		keySlab:               make([]byte, 0, 64<<10),
	}
	warm2Bytes := warm2.retainedBytes()
	if !textV2PostingRewriteTermPool.putPrepared(warm2, warm2Bytes) {
		t.Fatal("putPrepared(warm2) failed")
	}

	blocker, err := read.engine.allocator.AdmitNativeBytes(0)
	if err != nil {
		t.Fatalf("AdmitNativeBytes(blocker): %v", err)
	}
	defer blocker.Close()
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	const keepHeadroom = 512 << 10 // < 2 MiB warm2Bytes, plenty for small scan
	if avail <= keepHeadroom {
		t.Fatalf("unexpected low avail headroom=%d", avail)
	}
	if err := blocker.Resize(avail - keepHeadroom); err != nil {
		t.Fatalf("blocker.Resize: %v", err)
	}

	var fallbackTerm *textV2PostingRewriteTerm
	var midPoolCount, midPoolBytes int
	if err := scanTextV2PostingRewriteTerms(read.capture.Snapshot(), catalog, postingRoot, nil, func(term *textV2PostingRewriteTerm) error {
		if fallbackTerm == nil {
			fallbackTerm = term
			midPoolCount, midPoolBytes = textV2PostingRewriteTermPool.stats()
		}
		return nil
	}); err != nil {
		t.Fatalf("scanTextV2PostingRewriteTerms (fallback): %v", err)
	}
	if fallbackTerm == nil || fallbackTerm == warm2 {
		t.Fatalf("expected fresh fallback term when COW budget rejects warm2, got=%p warm2=%p", fallbackTerm, warm2)
	}
	if midPoolCount != 1 || midPoolBytes != warm2Bytes {
		t.Fatalf("expected warm2 requeued untouched mid-scan: got count=%d bytes=%d want (1, %d)",
			midPoolCount, midPoolBytes, warm2Bytes)
	}

	// Verify warm2 remained intact in the pool with liveByOrdUnderuseRuns still 1.
	foundWarm2 := false
	for {
		c, _ := textV2PostingRewriteTermPool.stats()
		if c == 0 {
			break
		}
		item := textV2PostingRewriteTermPool.get()
		if item == warm2 {
			foundWarm2 = true
			if item.liveByOrd == nil || item.liveByOrdHighWater != warmHW || item.liveByOrdUnderuseRuns != 1 {
				t.Fatalf("requeued warm2 state mutated: map=%v hw=%d underuse=%d",
					item.liveByOrd != nil, item.liveByOrdHighWater, item.liveByOrdUnderuseRuns)
			}
		}
	}
	if !foundWarm2 {
		t.Fatal("expected requeued warm2 to remain in pool")
	}
}
