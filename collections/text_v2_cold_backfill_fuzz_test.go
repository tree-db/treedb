package collections

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/rand"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
)

func TestCompareEncodedTextString_MatchesAppendTextString(t *testing.T) {
	samples := []string{
		"",
		"a",
		"b",
		"aa",
		"bb",
		"aaa",
		strings.Repeat("a", 127),
		strings.Repeat("z", 127),
		strings.Repeat("a", 128),
		strings.Repeat("a", 129),
		strings.Repeat("b", 129),
		strings.Repeat("a", 255),
		strings.Repeat("a", 256),
		strings.Repeat("z", 256),
		strings.Repeat("m", 300),
	}
	for i, a := range samples {
		ea := appendTextString(nil, a)
		for j, b := range samples {
			eb := appendTextString(nil, b)
			got := compareEncodedTextString(a, b)
			want := bytes.Compare(ea, eb)
			if (got < 0) != (want < 0) || (got > 0) != (want > 0) || (got == 0) != (want == 0) {
				t.Fatalf("samples[%d](len=%d) vs samples[%d](len=%d): got=%d want=%d", i, len(a), j, len(b), got, want)
			}
		}
	}
}

func TestTextV2Backfill_PopulatesTightSummary(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() { _ = closeBackend() })
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "articles"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 0; i < 160; i++ {
		id := []byte(fmt.Sprintf("doc-%04d", i))
		doc := []byte(fmt.Sprintf(`{"title":"alpha %d","body":"%s beta"}`, i, strings.Repeat("word ", 1+(i%5))))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}

	def := TextIndexDefinition{
		Name:           "fts",
		Version:        TextIndexVersionV2,
		Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
		Analyzer:       TextAnalyzerSimple,
		StorePositions: true,
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	snap := backend.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	t.Cleanup(func() { _ = snap.Close() })
	catalog, err := loadCollectionCatalog(snap, "articles")
	if err != nil || catalog == nil {
		t.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	pbRoot := collectionTextV2PostingBlocksRootName("articles", "fts")
	it, err := collectionIteratorAtCatalogRoot(snap, catalog, pbRoot, nil, nil, false)
	if err != nil || it == nil {
		t.Fatalf("collectionIteratorAtCatalogRoot: it=%v err=%v", it, err)
	}
	t.Cleanup(func() { _ = it.Close() })

	var blocksChecked int
	for it.Valid() {
		if it.IsDeleted() {
			it.Next()
			continue
		}
		key := it.UnsafeKey()
		if len(key) >= 2 && key[1] == textV2KeyKindPostingBlock {
			block, err := decodeTextV2PostingBlockValue(it.UnsafeValue())
			if err != nil {
				t.Fatalf("decodeTextV2PostingBlockValue: %v", err)
			}
			blocksChecked++
			if !block.Summary.HasTightSummary {
				t.Fatalf("posting block %d missing HasTightSummary (flags=0x%x)", blocksChecked, block.Flags)
			}
			if len(block.Summary.MinFieldLengths) != 2 {
				t.Fatalf("posting block %d MinFieldLengths=%v want len 2", blocksChecked, block.Summary.MinFieldLengths)
			}
			if len(block.Summary.MinDocumentID) == 0 {
				t.Fatalf("posting block %d MinDocumentID empty", blocksChecked)
			}
		}
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("it.Error: %v", err)
	}
	if blocksChecked == 0 {
		t.Fatalf("expected > 0 posting blocks")
	}
}

type coldBackfillKV struct {
	k []byte
	v []byte
}

func runColdBackfillWithBudgetAndDumpRoots(
	t *testing.T,
	meta *CollectionMeta,
	ids [][]byte,
	docs [][]byte,
	def TextIndexDefinition,
	memBudget int,
) (map[string][]coldBackfillKV, TextIndexBackfillStats) {
	t.Helper()
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() { _ = closeBackend() })
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if len(ids) > 0 {
		insertDocs := docs
		if meta.Options.DocumentFormat == DocumentFormatTemplateV1 {
			insertDocs = make([][]byte, len(docs))
			for i, d := range docs {
				enc, err := EncodeTemplateV1DocumentJSON(d)
				if err != nil {
					t.Fatalf("EncodeTemplateV1DocumentJSON(%d): %v", i, err)
				}
				insertDocs[i] = enc
			}
		}
		if _, err := col.InsertBatch(ids, insertDocs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}
	if err := col.flushCollectionWriteDomainsForSchemaMutation(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	snap := backend.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, meta.Name)
	if err != nil || catalog == nil {
		t.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	baseMeta := catalog.meta
	baseOptions, err := collectionPlannerOptionsForDB(backend, baseMeta)
	if err != nil {
		t.Fatalf("collectionPlannerOptionsForDB: %v", err)
	}
	baseOptions = collectionOptionsWithTemplateV1Resolver(baseOptions, snap, catalog)
	newMeta, normalizedDef, err := addTextIndexToCollectionMeta(baseMeta, def)
	if err != nil {
		t.Fatalf("addTextIndexToCollectionMeta: %v", err)
	}

	group, err := backend.BeginRootPublicationBuildGroupFromSnapshot(snap)
	if err != nil {
		t.Fatalf("BeginRootPublicationBuildGroupFromSnapshot: %v", err)
	}
	defer func() { _ = group.Close() }()

	primaryRootName := collectionPrimaryRootName(baseMeta.Name)
	var primaryIter iterator.UnsafeIterator
	if catalog.rootID(primaryRootName) != 0 {
		primaryIter, err = collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, nil, nil, false)
		if err != nil {
			t.Fatalf("primaryIter: %v", err)
		}
		if primaryIter != nil {
			defer func() { _ = primaryIter.Close() }()
		}
	}

	res, err := buildTextV2PhysicalRootsInGroup(context.Background(), group, textV2ColdBackfillInput{
		PrimaryIter:          primaryIter,
		Meta:                 baseMeta,
		Def:                  normalizedDef,
		PlannerOpts:          baseOptions,
		MemBudgetBytes:       memBudget,
		CheckInlineThreshold: backend.HasValueLogAppender(),
	})
	if err != nil {
		t.Fatalf("buildTextV2PhysicalRootsInGroup(budget=%d): %v", memBudget, err)
	}
	for i, rootID := range res.RootIDs {
		if rootID == 0 {
			t.Fatalf("root %s has rootID=0", res.RootNames[i])
		}
	}

	baseRootIDs := make(map[string]uint64, len(res.RootNames)+1)
	baseRootIDs[primaryRootName] = catalog.rootID(primaryRootName)
	for _, rootName := range res.RootNames {
		baseRootIDs[rootName] = catalog.rootID(rootName)
	}
	sysIter, err := col.buildSchemaAndRootDescriptorSystemIterator(baseMeta, newMeta, res.RootNames, baseRootIDs, res.RootIDs)
	if err != nil {
		t.Fatalf("buildSchemaAndRootDescriptorSystemIterator: %v", err)
	}
	system := batch.New(nil, int(^uint(0)>>1))
	defer func() { _ = system.Close() }()
	if err := drainSystemIteratorToBatch(sysIter, system); err != nil {
		_ = sysIter.Close()
		t.Fatalf("drainSystemIteratorToBatch: %v", err)
	}
	_ = sysIter.Close()
	if err := group.BuildNativeSystemDelta(system); err != nil {
		t.Fatalf("BuildNativeSystemDelta: %v", err)
	}
	physical := backend.NewPhysicalBatch().(*backenddb.Batch)
	defer func() { _ = physical.Close() }()
	if err := physical.SetRootPublicationBuildGroup(group, true); err != nil {
		t.Fatalf("SetRootPublicationBuildGroup: %v", err)
	}
	if err := physical.Write(); err != nil {
		t.Fatalf("physical.Write: %v", err)
	}
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}
	col.setMeta(newMeta)

	// Verify TextIndexStorageStats (inspectTextV2RootContext) passes cleanly on all 7 roots.
	if _, err := col.TextIndexStorageStats(normalizedDef.Name); err != nil {
		t.Fatalf("TextIndexStorageStats(budget=%d): %v", memBudget, err)
	}

	// Dump all 7 roots bit-for-bit.
	postSnap := backend.AcquireSnapshot()
	if postSnap == nil {
		t.Fatalf("postSnap nil")
	}
	defer func() { _ = postSnap.Close() }()
	postCatalog, err := loadCollectionCatalog(postSnap, meta.Name)
	if err != nil || postCatalog == nil {
		t.Fatalf("postCatalog: %v", err)
	}
	dump := make(map[string][]coldBackfillKV, len(res.RootNames))
	for _, rootName := range res.RootNames {
		it, err := collectionIteratorAtCatalogRoot(postSnap, postCatalog, rootName, nil, nil, false)
		if err != nil || it == nil {
			t.Fatalf("dump iter %s: it=%v err=%v", rootName, it, err)
		}
		var kvs []coldBackfillKV
		for it.Valid() {
			if !it.IsDeleted() {
				kvs = append(kvs, coldBackfillKV{
					k: bytes.Clone(it.UnsafeKey()),
					v: bytes.Clone(it.UnsafeValue()),
				})
			}
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("dump iter %s err: %v", rootName, err)
		}
		_ = it.Close()
		dump[rootName] = kvs
	}
	return dump, res.Stats
}

func assertColdBackfillDumpsEqual(t *testing.T, label string, want, got map[string][]coldBackfillKV) {
	t.Helper()
	if len(want) != len(got) {
		t.Fatalf("%s: root count got=%d want=%d", label, len(got), len(want))
	}
	for rootName, wantKVs := range want {
		gotKVs := got[rootName]
		if len(gotKVs) != len(wantKVs) {
			t.Fatalf("%s root=%s: entry count got=%d want=%d", label, rootName, len(gotKVs), len(wantKVs))
		}
		for i := range wantKVs {
			if !bytes.Equal(gotKVs[i].k, wantKVs[i].k) {
				t.Fatalf("%s root=%s[%d]: key mismatch\n got=%x\nwant=%x", label, rootName, i, gotKVs[i].k, wantKVs[i].k)
			}
			if !bytes.Equal(gotKVs[i].v, wantKVs[i].v) {
				t.Fatalf("%s root=%s[%d]: val mismatch (key=%x)\n got=%x\nwant=%x", label, rootName, i, wantKVs[i].k, gotKVs[i].v, wantKVs[i].v)
			}
		}
	}
}

func TestTextV2ColdBackfill_MultiRunTinyBudgetExactParity(t *testing.T) {
	// Isolate TMPDIR to prove 0 OS temporary files are created.
	tmpSpy := t.TempDir()
	t.Setenv("TMPDIR", tmpSpy)

	long128 := strings.Repeat("x", 128)
	long129 := strings.Repeat("y", 129)
	long256 := strings.Repeat("z", 256)
	long300 := strings.Repeat("w", 300)

	const docCount = 180
	ids := make([][]byte, docCount)
	docs := make([][]byte, docCount)
	for i := 0; i < docCount; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		var extra string
		switch i % 4 {
		case 0:
			extra = " " + long128 + " " + long256
		case 1:
			extra = " " + long129 + " " + long300
		case 2:
			extra = " bb aaa"
		default:
			extra = ` escaped \"quote\" text`
		}
		docs[i] = []byte(fmt.Sprintf(
			`{"title":"article %d alpha%s","body":"the quick brown fox %d beta gamma","tags":["tag%d","common"]}`,
			i, extra, i%7, i%5,
		))
	}

	cases := []struct {
		name string
		meta *CollectionMeta
		ids  [][]byte
		docs [][]byte
		def  TextIndexDefinition
	}{
		{
			name: "positions_and_offsets_multi_field_long_tokens",
			meta: &CollectionMeta{Name: "articles"},
			ids:  ids,
			docs: docs,
			def: TextIndexDefinition{
				Name:            "fts",
				Version:         TextIndexVersionV2,
				Fields:          []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}, {Field: "tags", Weight: 1}},
				Analyzer:        TextAnalyzerSimple,
				AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 512},
				StorePositions:  true,
				StoreOffsets:    true,
			},
		},
		{
			name: "no_positions",
			meta: &CollectionMeta{Name: "articles_nopos"},
			ids:  ids,
			docs: docs,
			def: TextIndexDefinition{
				Name:            "fts",
				Version:         TextIndexVersionV2,
				Fields:          []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
				Analyzer:        TextAnalyzerSimple,
				AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 512},
				StorePositions:  false,
			},
		},
		{
			name: "empty_collection",
			meta: &CollectionMeta{Name: "empty_col"},
			ids:  nil,
			docs: nil,
			def: TextIndexDefinition{
				Name:           "fts",
				Version:        TextIndexVersionV2,
				Fields:         []TextIndexField{{Field: "title", Weight: 1}},
				Analyzer:       TextAnalyzerSimple,
				StorePositions: true,
			},
		},
		{
			name: "template_v1_collection",
			meta: &CollectionMeta{
				Name:    "tmpl_col",
				Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
			},
			ids:  ids[:64],
			docs: docs[:64],
			def: TextIndexDefinition{
				Name:            "fts",
				Version:         TextIndexVersionV2,
				Fields:          []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
				Analyzer:        TextAnalyzerSimple,
				AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 512},
				StorePositions:  true,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wantDump, wantStats := runColdBackfillWithBudgetAndDumpRoots(t, tc.meta, tc.ids, tc.docs, tc.def, 64<<20)
			for _, budget := range []int{1024, 8192, 65536} {
				gotDump, gotStats := runColdBackfillWithBudgetAndDumpRoots(t, tc.meta, tc.ids, tc.docs, tc.def, budget)
				assertColdBackfillDumpsEqual(t, fmt.Sprintf("%s/budget=%d", tc.name, budget), wantDump, gotDump)
				if gotStats != wantStats {
					t.Fatalf("%s budget=%d stats mismatch:\n got=%+v\nwant=%+v", tc.name, budget, gotStats, wantStats)
				}
			}
		})
	}

	entries, err := os.ReadDir(tmpSpy)
	if err != nil {
		t.Fatalf("ReadDir(TMPDIR): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected 0 temp files in TMPDIR, found %d", len(entries))
	}
}

func TestTextV2ColdBackfill_OversizedDocDoesNotFragmentSubsequentRuns(t *testing.T) {
	const budgetBytes = 32 << 10 // 32 KiB
	w := newTextV2PostingWindow(2, budgetBytes)
	var runs []*textV2PostingRunSegment
	freqs := []uint32{1, 1}

	// Single high-cardinality doc grows hash table well past budgetBytes.
	for i := 0; i < 4000; i++ {
		w.addPosting([]byte(fmt.Sprintf("bigterm-%05d", i)), 1, freqs)
	}
	if !w.shouldFlush() {
		t.Fatalf("expected oversized doc to trigger flush")
	}
	runs = append(runs, w.sealRun())
	if len(w.table) != 0 || w.approxBytes != 0 {
		t.Fatalf("expected oversized table released on reset, got len(table)=%d approxBytes=%d", len(w.table), w.approxBytes)
	}

	// 50 subsequent small docs must coalesce into a handful of runs, not 50 separate runs.
	for doc := uint64(2); doc <= 51; doc++ {
		w.addPosting([]byte("common"), doc, freqs)
		w.addPosting([]byte(fmt.Sprintf("small-%d", doc%5)), doc, freqs)
		if w.shouldFlush() {
			runs = append(runs, w.sealRun())
		}
	}
	if seg := w.sealRun(); seg != nil {
		runs = append(runs, seg)
	}
	// Run 0 is the oversized doc; all 50 small docs fit comfortably in 1 additional run.
	if len(runs) > 3 {
		t.Fatalf("expected <= 3 total runs after oversized doc + 50 small docs, got %d", len(runs))
	}
}

func TestCreateTextIndex_PreservesPointerBackedSystemEntries(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.ValueLog.PointerThreshold = 1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() { _ = closeBackend() })
	mgr := NewCollectionManager(backend)
	t.Cleanup(func() { _ = mgr.Close() })

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "articles"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("doc-1"), []byte(`{"title":"hello","body":"world"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// Write a pointer-backed entry into the system root (simulating dictdb / templatedb).
	sysKey := []byte("dict/test/pointer-entry")
	sysVal := bytes.Repeat([]byte("pointer-backed-system-payload-"), 16)
	group, err := backend.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatalf("BeginRootPublicationBuildGroup: %v", err)
	}
	ptrs, err := group.AppendNativeValueLogValues([][]byte{sysVal})
	if err != nil {
		_ = group.Close()
		t.Fatalf("AppendNativeValueLogValues: %v", err)
	}
	sysDelta := batch.New(nil, 1)
	if err := sysDelta.SetPointer(sysKey, ptrs[0]); err != nil {
		_ = sysDelta.Close()
		_ = group.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := group.BuildNativeSystemDelta(sysDelta); err != nil {
		_ = sysDelta.Close()
		_ = group.Close()
		t.Fatalf("BuildNativeSystemDelta: %v", err)
	}
	_ = sysDelta.Close()
	phys := backend.NewPhysicalBatch().(*backenddb.Batch)
	if err := phys.SetRootPublicationBuildGroup(group, true); err != nil {
		_ = phys.Close()
		_ = group.Close()
		t.Fatalf("SetRootPublicationBuildGroup: %v", err)
	}
	if err := phys.Write(); err != nil {
		_ = phys.Close()
		_ = group.Close()
		t.Fatalf("phys.Write: %v", err)
	}
	_ = phys.Close()
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}

	// Now create a text index and verify the pointer-backed system entry is preserved intact.
	def := TextIndexDefinition{
		Name:           "fts",
		Version:        TextIndexVersionV2,
		Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
		Analyzer:       TextAnalyzerSimple,
		StorePositions: true,
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	postSnap := backend.AcquireSnapshot()
	if postSnap == nil {
		t.Fatalf("AcquireSnapshot nil")
	}
	defer func() { _ = postSnap.Close() }()
	gotVal, ok, err := getSystemValue(postSnap, string(sysKey))
	if err != nil || !ok {
		t.Fatalf("getSystemValue after CreateTextIndex: ok=%v err=%v", ok, err)
	}
	if !bytes.Equal(gotVal, sysVal) {
		t.Fatalf("pointer-backed system entry value mismatch after CreateTextIndex: got len=%d want len=%d", len(gotVal), len(sysVal))
	}
	sysCheckIt, err := postSnap.IteratorAtRoot(snapshotSystemRoot(postSnap), sysKey, nil)
	if err != nil {
		t.Fatalf("IteratorAtRoot: %v", err)
	}
	defer func() { _ = sysCheckIt.Close() }()
	if !sysCheckIt.Valid() || !bytes.Equal(sysCheckIt.UnsafeKey(), sysKey) {
		t.Fatalf("missing system key %q in system root iterator", sysKey)
	}
	_, gotPtr, gotFlags := sysCheckIt.UnsafeEntry()
	if gotFlags&node.FlagPointer == 0 {
		t.Fatalf("pointer-backed system entry lost FlagPointer after CreateTextIndex (flags=0x%x)", gotFlags)
	}
	if gotPtr != ptrs[0] {
		t.Fatalf("pointer-backed system entry ValuePtr mismatch: got=%+v want=%+v", gotPtr, ptrs[0])
	}
}

func FuzzTextV2IncrementalBackfillParity(f *testing.F) {
	f.Add(uint64(1), uint8(24), true, false)
	f.Add(uint64(42), uint8(40), true, true)
	f.Add(uint64(99), uint8(16), false, false)

	f.Fuzz(func(t *testing.T, seed uint64, rawDocCount uint8, storePositions bool, storeOffsets bool) {
		docCount := int(rawDocCount%48) + 1
		rng := rand.New(rand.NewSource(int64(seed)))
		vocab := []string{
			"a", "bb", "aaa", "alpha", "beta", "gamma", "delta", "engine", "storage",
			strings.Repeat("k", 127), strings.Repeat("m", 128), strings.Repeat("n", 129), strings.Repeat("p", 256),
		}
		ids := make([][]byte, docCount)
		docs := make([][]byte, docCount)
		for i := 0; i < docCount; i++ {
			ids[i] = []byte(fmt.Sprintf("fdoc-%04d", i))
			var titleWords, bodyWords []string
			nt := 1 + rng.Intn(5)
			for j := 0; j < nt; j++ {
				titleWords = append(titleWords, vocab[rng.Intn(len(vocab))])
			}
			nb := 1 + rng.Intn(12)
			for j := 0; j < nb; j++ {
				bodyWords = append(bodyWords, vocab[rng.Intn(len(vocab))])
			}
			docs[i] = []byte(fmt.Sprintf(`{"title":%q,"body":%q}`, strings.Join(titleWords, " "), strings.Join(bodyWords, " ")))
		}
		def := TextIndexDefinition{
			Name:            "fts",
			Version:         TextIndexVersionV2,
			Fields:          []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:        TextAnalyzerSimple,
			AnalyzerOptions: &TextAnalyzerOptions{MaxTokenBytes: 512},
			StorePositions:  storePositions,
			StoreOffsets:    storePositions && storeOffsets,
		}
		meta := &CollectionMeta{Name: "fuzz_col"}

		// 1. Multi-run budget independence: K >> 1 (1 KiB) vs K = 1 (64 MiB) bit-for-bit across all 7 roots.
		wantDump, wantStats := runColdBackfillWithBudgetAndDumpRoots(t, meta, ids, docs, def, 64<<20)
		gotDump, gotStats := runColdBackfillWithBudgetAndDumpRoots(t, meta, ids, docs, def, 1024)
		assertColdBackfillDumpsEqual(t, "fuzz", wantDump, gotDump)
		if gotStats != wantStats {
			t.Fatalf("fuzz stats mismatch:\n got=%+v\nwant=%+v", gotStats, wantStats)
		}

		// 2. Independent incremental-indexing reference: create index BEFORE InsertBatch
		// (exercising analyzeTextIndexDocument + incremental write path) vs cold backfill CreateTextIndex.
		openPair := func(withIndexUpfront bool) *Collection {
			dir := t.TempDir()
			opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			t.Cleanup(func() { _ = closeBackend() })
			mgr := NewCollectionManager(backend)
			t.Cleanup(func() { _ = mgr.Close() })
			m := &CollectionMeta{Name: "parity"}
			if withIndexUpfront {
				m.TextIndexes = []TextIndexDefinition{def}
			}
			if _, err := mgr.CreateCollection(m); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("parity")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if !withIndexUpfront {
				if _, _, err := col.CreateTextIndex(def); err != nil {
					t.Fatalf("CreateTextIndex: %v", err)
				}
			}
			return col
		}
		incCol := openPair(true)
		coldCol := openPair(false)

		incStorage, err := incCol.TextIndexStorageStats(def.Name)
		if err != nil {
			t.Fatalf("inc TextIndexStorageStats: %v", err)
		}
		coldStorage, err := coldCol.TextIndexStorageStats(def.Name)
		if err != nil {
			t.Fatalf("cold TextIndexStorageStats: %v", err)
		}
		if incStorage.V2LiveDocuments != coldStorage.V2LiveDocuments ||
			incStorage.V2TermStats != coldStorage.V2TermStats ||
			incStorage.V2PositionEntries != coldStorage.V2PositionEntries {
			t.Fatalf("storage stats mismatch vs incremental: cold=%+v inc=%+v", coldStorage, incStorage)
		}

		queries := []TextSearchOptions{
			{IndexName: def.Name, Query: "alpha engine", Operator: TextSearchOperatorOR, TopK: docCount},
			{IndexName: def.Name, Query: "alpha beta", Operator: TextSearchOperatorAND, TopK: docCount},
			{IndexName: def.Name, Query: strings.Repeat("p", 256), Operator: TextSearchOperatorOR, TopK: docCount},
		}
		if storePositions {
			queries = append(queries, TextSearchOptions{IndexName: def.Name, Phrase: &TextSearchPhraseQuery{Query: "alpha beta"}, TopK: docCount})
		}
		for qi, q := range queries {
			incResp, err := incCol.SearchTextContext(context.Background(), q)
			if err != nil {
				t.Fatalf("inc search[%d]: %v", qi, err)
			}
			coldResp, err := coldCol.SearchTextContext(context.Background(), q)
			if err != nil {
				t.Fatalf("cold search[%d]: %v", qi, err)
			}
			if len(coldResp.Results) != len(incResp.Results) {
				t.Fatalf("search[%d] len got=%d want=%d", qi, len(coldResp.Results), len(incResp.Results))
			}
			for i := range coldResp.Results {
				if !bytes.Equal(coldResp.Results[i].DocumentID, incResp.Results[i].DocumentID) {
					t.Fatalf("search[%d][%d] docID got=%s want=%s", qi, i, coldResp.Results[i].DocumentID, incResp.Results[i].DocumentID)
				}
				if math.Abs(coldResp.Results[i].Score-incResp.Results[i].Score) > 1e-12 {
					t.Fatalf("search[%d][%d] score got=%.15f want=%.15f", qi, i, coldResp.Results[i].Score, incResp.Results[i].Score)
				}
				if !reflect.DeepEqual(coldResp.Results[i].TextMatches, incResp.Results[i].TextMatches) {
					t.Fatalf("search[%d][%d] TextMatches got=%+v want=%+v", qi, i, coldResp.Results[i].TextMatches, incResp.Results[i].TextMatches)
				}
			}
		}
	})
}

func BenchmarkCreateTextIndex_10kDocs300MB(b *testing.B) {
	const (
		docCount   = 10000
		docBodyLen = 30 * 1024 // ~30 KB per doc -> ~300 MB raw text
	)
	// Build a realistic Zipf-like English vocabulary (~20,000 terms) deterministically.
	vocab := make([]string, 20000)
	for i := range vocab {
		vocab[i] = fmt.Sprintf("term%05d", i)
	}
	rng := rand.New(rand.NewSource(20260449))
	zipf := rand.NewZipf(rng, 1.15, 1.0, uint64(len(vocab)-1))

	// Pre-generate 64 diverse ~30 KB templates and combine with unique per-doc tokens
	// so dataset generation is fast while producing ~300 MB of realistic Zipf prose.
	const numTemplates = 64
	templates := make([]string, numTemplates)
	var sb strings.Builder
	for t := 0; t < numTemplates; t++ {
		sb.Reset()
		for sb.Len() < docBodyLen {
			if sb.Len() > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(vocab[zipf.Uint64()])
		}
		templates[t] = sb.String()
	}

	tmpSpy := b.TempDir()
	b.Setenv("TMPDIR", tmpSpy)

	b.ReportAllocs()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		dir := b.TempDir()
		opts := treedb.OptionsForSemantic(treedb.ProfileNoWALFast, dir)
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(backend)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wiki"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("wiki")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}

		var totalRawTextBytes int64
		const batchSize = 100
		ids := make([][]byte, batchSize)
		docs := make([][]byte, batchSize)
		idBufs := make([][]byte, batchSize)
		docBufs := make([][]byte, batchSize)
		for start := 0; start < docCount; start += batchSize {
			end := start + batchSize
			if end > docCount {
				end = docCount
			}
			n := end - start
			for k := 0; k < n; k++ {
				i := start + k
				idBufs[k] = fmt.Appendf(idBufs[k][:0], "wiki-%06d", i)
				body := templates[i%numTemplates]
				title := fmt.Sprintf("Article %d %s %s", i, vocab[i%500], vocab[(i*7)%2000])
				dbuf := docBufs[k][:0]
				dbuf = append(dbuf, `{"title":"`...)
				dbuf = append(dbuf, title...)
				dbuf = append(dbuf, `","body":"`...)
				dbuf = append(dbuf, body...)
				dbuf = append(dbuf, `"}`...)
				docBufs[k] = dbuf
				totalRawTextBytes += int64(len(title) + len(body))
				ids[k] = idBufs[k]
				docs[k] = docBufs[k]
			}
			if _, err := col.InsertBatch(ids[:n], docs[:n]); err != nil {
				b.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
			}
		}
		ids = nil
		docs = nil
		idBufs = nil
		docBufs = nil
		if err := backend.Checkpoint(); err != nil {
			b.Fatalf("Checkpoint: %v", err)
		}
		runtime.GC()
		var baseMem runtime.MemStats
		runtime.ReadMemStats(&baseMem)

		var peakHeapAlloc, peakHeapInuse atomic.Uint64
		peakHeapAlloc.Store(baseMem.HeapAlloc)
		peakHeapInuse.Store(baseMem.HeapInuse)
		stopSample := make(chan struct{})
		sampleDone := make(chan struct{})
		go func() {
			defer close(sampleDone)
			ticker := time.NewTicker(25 * time.Millisecond)
			defer ticker.Stop()
			var m runtime.MemStats
			for {
				select {
				case <-stopSample:
					return
				case <-ticker.C:
					runtime.ReadMemStats(&m)
					for {
						cur := peakHeapAlloc.Load()
						if m.HeapAlloc <= cur || peakHeapAlloc.CompareAndSwap(cur, m.HeapAlloc) {
							break
						}
					}
					for {
						cur := peakHeapInuse.Load()
						if m.HeapInuse <= cur || peakHeapInuse.CompareAndSwap(cur, m.HeapInuse) {
							break
						}
					}
				}
			}
		}()

		def := TextIndexDefinition{
			Name:           "fts",
			Version:        TextIndexVersionV2,
			Fields:         []TextIndexField{{Field: "title", Weight: 2}, {Field: "body", Weight: 1}},
			Analyzer:       TextAnalyzerSimple,
			StorePositions: true,
		}

		startTime := time.Now()
		b.StartTimer()
		_, stats, err := col.CreateTextIndex(def)
		b.StopTimer()
		elapsed := time.Since(startTime)

		close(stopSample)
		<-sampleDone
		if err != nil {
			b.Fatalf("CreateTextIndex: %v", err)
		}

		var postMem, postGCMem runtime.MemStats
		runtime.ReadMemStats(&postMem)
		if postMem.HeapAlloc > peakHeapAlloc.Load() {
			peakHeapAlloc.Store(postMem.HeapAlloc)
		}
		if postMem.HeapInuse > peakHeapInuse.Load() {
			peakHeapInuse.Store(postMem.HeapInuse)
		}
		runtime.GC()
		runtime.ReadMemStats(&postGCMem)

		baseMiB := float64(baseMem.HeapAlloc) / (1024 * 1024)
		peakMiB := float64(peakHeapAlloc.Load()) / (1024 * 1024)
		deltaAllocMiB := float64(peakHeapAlloc.Load()-min(peakHeapAlloc.Load(), baseMem.HeapAlloc)) / (1024 * 1024)
		deltaInuseMiB := float64(peakHeapInuse.Load()-min(peakHeapInuse.Load(), baseMem.HeapInuse)) / (1024 * 1024)
		postGCMiB := float64(postGCMem.HeapAlloc) / (1024 * 1024)
		mbPerSec := (float64(totalRawTextBytes) / (1024 * 1024)) / elapsed.Seconds()

		b.ReportMetric(mbPerSec, "MB/s")
		b.ReportMetric(baseMiB, "base_heap_MiB")
		b.ReportMetric(peakMiB, "peak_heap_MiB")
		b.ReportMetric(deltaAllocMiB, "peak_heap_alloc_delta_MiB")
		b.ReportMetric(deltaInuseMiB, "peak_heap_inuse_delta_MiB")
		b.ReportMetric(postGCMiB, "post_gc_heap_MiB")
		b.ReportMetric(float64(stats.V2PostingBlocks), "posting_blocks")

		tmpEntries, err := os.ReadDir(tmpSpy)
		if err != nil {
			b.Fatalf("ReadDir(TMPDIR): %v", err)
		}
		if len(tmpEntries) != 0 {
			b.Fatalf("expected 0 temp files in TMPDIR, found %d", len(tmpEntries))
		}

		_ = mgr.Close()
		_ = closeBackend()
	}
}

func TestColdPosSortKeysMatchesCompareEncodedTextString(t *testing.T) {
	rawTerms := []string{
		"a", "b", "aa", "ab", "ba",
		"1234567", "12345678", "12345679",
		"samepref_alpha", "samepref_beta", "samepref_alpha2", "samepref_0",
		"w0", "w1", "w10", "w99", "w100", "w99999",
		strings.Repeat("x", 127),
		strings.Repeat("x", 128),
		strings.Repeat("x", 129),
		strings.Repeat("x", 255),
		strings.Repeat("x", 256), // uvarint(256)=[0x80,0x02] sorts before uvarint(129)=[0x81,0x01]
		strings.Repeat("y", 128),
		strings.Repeat("z", 300),
	}

	var arena []byte
	terms := make([]coldAnalyzedDocTerm, len(rawTerms))
	keys := make([]coldPosSortKey, len(rawTerms))
	for i, s := range rawTerms {
		off := uint32(len(arena))
		arena = append(arena, s...)
		terms[i] = coldAnalyzedDocTerm{termOff: off, termLen: uint32(len(s))}
		keys[i] = coldPosSortKey{
			prefix:  packColdPosTermPrefix(arena[off : off+uint32(len(s))]),
			termLen: uint32(len(s)),
			termIdx: int32(i),
		}
	}

	sortColdPosKeys(keys, terms, arena)

	expected := append([]string(nil), rawTerms...)
	slices.SortFunc(expected, compareEncodedTextString)

	for i, k := range keys {
		got := rawTerms[k.termIdx]
		if got != expected[i] {
			t.Fatalf("mismatch at index %d: got len=%d %q, want len=%d %q", i, len(got), got, len(expected[i]), expected[i])
		}
	}
}
