package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
)

func TestTextV2RewriteMergePurgesStaleTombstonesPositionsAndReopens2630(t *testing.T) {
	dir := t.TempDir()
	d := openTextV2TestDB(t, dir, false)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, StorePositions: true, Fields: []TextIndexField{{Field: "body"}}}
	if _, err := col.InsertBatch([][]byte{[]byte("d1"), []byte("d2"), []byte("d3")}, [][]byte{
		[]byte(`{"body":"refund old keep"}`),
		[]byte(`{"body":"refund delete keep"}`),
		[]byte(`{"body":"shipping keep"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if _, _, err := col.Update([]byte("d1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"body":"updated keep"}`), true, nil
	}); err != nil {
		t.Fatalf("Update d1: %v", err)
	}
	if deleted, err := col.DeleteBatch([][]byte{[]byte("d2")}); err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch d2 deleted=%d err=%v", deleted, err)
	}
	if _, err := col.Insert([]byte("d4"), []byte(`{"body":"refund refund live"}`)); err != nil {
		t.Fatalf("Insert d4: %v", err)
	}

	beforeStats, err := col.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats before: %v", err)
	}
	if beforeStats.V2DeletedDocs == 0 || beforeStats.V2MicroPostingBlocks == 0 || beforeStats.V2RewriteMergeState != TextIndexRewriteMergeStatePending {
		t.Fatalf("before stats=%+v want pending tombstones/micro blocks", beforeStats)
	}
	beforeRefund, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil {
		t.Fatalf("refund before rewrite: %v", err)
	}
	if gotIDs := textSearchResultIDs2630(beforeRefund); !slicesEqualStrings(gotIDs, []string{"d4"}) {
		t.Fatalf("refund before ids=%v response=%+v want only d4", gotIDs, beforeRefund)
	}

	stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{TargetPostingsPerBlock: 8})
	if err != nil {
		t.Fatalf("RewriteTextIndex: %v", err)
	}
	if stats.Noop || stats.TermsRewritten == 0 || stats.StalePostingsPurged == 0 || stats.TombstoneDocIDEntriesPurged != 1 || stats.PostingBlocksWritten == 0 {
		t.Fatalf("rewrite stats=%+v want rewritten stale/tombstone purge", stats)
	}
	afterStats, err := col.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats after: %v", err)
	}
	if afterStats.V2DeletedDocs != 0 || afterStats.V2MicroPostingBlocks != 0 || afterStats.V2RewriteMergeState != TextIndexRewriteMergeStateCompacted {
		t.Fatalf("after stats=%+v want compacted no tombstones/micro blocks", afterStats)
	}
	if afterStats.V2PostingBlocks >= beforeStats.V2PostingBlocks {
		t.Fatalf("posting blocks before=%d after=%d want coalesced fewer blocks", beforeStats.V2PostingBlocks, afterStats.V2PostingBlocks)
	}
	if status, err := col.TextIndexStatus("lexical"); err != nil || status.RewriteMergeState != TextIndexRewriteMergeStateReady || status.FailClosed {
		t.Fatalf("TextIndexStatus after=%+v err=%v want lightweight ready", status, err)
	}

	refund, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 10})
	if err != nil {
		t.Fatalf("refund after rewrite detailed: %v", err)
	}
	if gotIDs := textSearchResultIDs2630(refund); !slicesEqualStrings(gotIDs, []string{"d4"}) || refund.Stats.TextMatchDetailsBuilt != 1 || len(refund.Results[0].TextMatches) == 0 {
		t.Fatalf("refund after response=%+v ids=%v want detailed d4 with lazy details", refund, gotIDs)
	}
	old, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "old OR delete", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil {
		t.Fatalf("old/delete after rewrite: %v", err)
	}
	if len(old.Results) != 0 {
		t.Fatalf("old/delete results=%+v want stale terms purged", old.Results)
	}
	updated, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "updated", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil || len(updated.Results) != 1 || string(updated.Results[0].DocumentID) != "d1" {
		t.Fatalf("updated after rewrite response=%+v err=%v want d1", updated, err)
	}

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened := openTextV2TestDB(t, dir, false)
	defer func() { _ = reopened.Close() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection reopened: %v", err)
	}
	reopenedRefund, err := reopenedCol.SearchText(TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 10})
	if err != nil {
		t.Fatalf("reopened refund: %v", err)
	}
	if gotIDs := textSearchResultIDs2630(reopenedRefund); !slicesEqualStrings(gotIDs, []string{"d4"}) || reopenedRefund.Stats.TextMatchDetailsBuilt != 1 {
		t.Fatalf("reopened refund=%+v ids=%v want d4 detailed", reopenedRefund, gotIDs)
	}
}

func TestTextV2RewritePurgesSameIDReinsertTombstones2630(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("same"), []byte(`{"body":"old tombstone token"}`)); err != nil {
		t.Fatalf("Insert same old: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if deleted, err := col.DeleteBatch([][]byte{[]byte("same")}); err != nil || deleted != 1 {
		t.Fatalf("DeleteBatch same deleted=%d err=%v", deleted, err)
	}
	if _, err := col.Insert([]byte("same"), []byte(`{"body":"live replacement token"}`)); err != nil {
		t.Fatalf("Insert same replacement: %v", err)
	}

	beforeStats, err := col.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats before: %v", err)
	}
	if beforeStats.V2DeletedDocs != 1 || beforeStats.V2RewriteMergeState != TextIndexRewriteMergeStatePending {
		t.Fatalf("before stats=%+v want one overwritten tombstone pending", beforeStats)
	}
	old, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "old", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil || len(old.Results) != 0 {
		t.Fatalf("old before rewrite response=%+v err=%v want no deleted result", old, err)
	}
	live, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "live", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil || len(live.Results) != 1 || string(live.Results[0].DocumentID) != "same" {
		t.Fatalf("live before rewrite response=%+v err=%v want replacement", live, err)
	}

	stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{TargetPostingsPerBlock: 8})
	if err != nil {
		t.Fatalf("RewriteTextIndex: %v", err)
	}
	if stats.TombstoneDocIDEntriesPurged != 0 || stats.TombstoneDocMapEntriesPurged != 1 || stats.TombstoneNormEntriesPurged != 1 {
		t.Fatalf("rewrite stats=%+v want same-ID tombstone purged from docmap/norm without docID tombstone", stats)
	}
	afterStats, err := col.TextIndexStorageStats("lexical")
	if err != nil {
		t.Fatalf("TextIndexStorageStats after: %v", err)
	}
	if afterStats.V2DeletedDocs != 0 || afterStats.V2RewriteMergeState != TextIndexRewriteMergeStateCompacted {
		t.Fatalf("after stats=%+v want compacted tombstone-free status", afterStats)
	}
	oldAfter, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "old", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil || len(oldAfter.Results) != 0 {
		t.Fatalf("old after rewrite response=%+v err=%v want no deleted result", oldAfter, err)
	}
	liveAfter, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "live", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil || len(liveAfter.Results) != 1 || string(liveAfter.Results[0].DocumentID) != "same" {
		t.Fatalf("live after rewrite response=%+v err=%v want replacement", liveAfter, err)
	}
}

func TestTextV2RewriteSnapshotBoundAndConcurrentServing2630(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 64)
	docs := make([][]byte, 64)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"refund common token%d"}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	for i := 0; i < 16; i++ {
		id := []byte(fmt.Sprintf("doc-%03d", i))
		if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
			return []byte(`{"body":"updated common"}`), true, nil
		}); err != nil {
			t.Fatalf("Update %s: %v", id, err)
		}
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("catalog: %v", err)
	}
	idx, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		_ = snap.Close()
		t.Fatal("missing lexical index")
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				got, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 5, ResultMode: TextSearchResultModeScoreOnly})
				if err != nil {
					errCh <- err
					return
				}
				if len(got.Results) == 0 || got.Stats.DocumentsFetched != 0 || got.Stats.TextMatchDetailsBuilt != 0 {
					errCh <- fmt.Errorf("unexpected concurrent search response %+v", got)
					return
				}
			}
		}()
	}
	if _, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{TargetPostingsPerBlock: 16}); err != nil {
		_ = snap.Close()
		t.Fatalf("RewriteTextIndex: %v", err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent search: %v", err)
		}
	}

	oldResponse := TextSearchResponse{IndexName: "lexical"}
	oldResponse.Stats.QueryTerms = 1
	oldResponse.Stats.TextCandidatesRequested = 64
	old, err := executeTextV2SearchAtSnapshot(col, snap, catalog, idx, TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 64, ResultMode: TextSearchResultModeScoreOnly}, []string{"refund"}, TextSearchOperatorOR, 64, 256, textSearchResultScoreOnly, oldResponse)
	if closeErr := snap.Close(); closeErr != nil {
		t.Fatalf("snapshot close: %v", closeErr)
	}
	if err != nil {
		t.Fatalf("old snapshot search: %v", err)
	}
	if len(old.Results) != 48 {
		t.Fatalf("old snapshot refund results=%d want 48", len(old.Results))
	}
	current, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "refund", TopK: 64, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil {
		t.Fatalf("current refund search: %v", err)
	}
	if len(current.Results) != 48 || current.Stats.TextMatchDetailsBuilt != 0 || current.Stats.DocumentsFetched != 0 {
		t.Fatalf("current response=%+v want 48 score-only zero-doc", current)
	}
}

func TestTextV2RewriteStorageMaintenanceAndValueLogGC2630(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	prevGOMAXPROCS := runtime.GOMAXPROCS(2)
	t.Cleanup(func() { runtime.GOMAXPROCS(prevGOMAXPROCS) })

	dir := t.TempDir()
	d, closeDB := openTextV2PostingBlockCompressedDB2625(t, dir)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 96)
	docs := make([][]byte, 96)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"refund common policy %03d"}`, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}, StoragePolicy: RootStorageCompressed}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	for i := 0; i < 8; i++ {
		id := []byte(fmt.Sprintf("doc-%03d", i))
		if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
			return []byte(`{"body":"updated common policy"}`), true, nil
		}); err != nil {
			t.Fatalf("Update %s: %v", id, err)
		}
	}
	if deleted, err := col.DeleteBatch([][]byte{[]byte("doc-008"), []byte("doc-009")}); err != nil || deleted != 2 {
		t.Fatalf("DeleteBatch deleted=%d err=%v", deleted, err)
	}
	rootName := collectionTextV2PostingBlocksRootName("docs", "lexical")
	oldMicroKey := firstTextV2PostingBlockKeyForKind2630(t, d, "docs", rootName, "updated", textV2PostingBlockKindMicro)
	if oldMicroKey == nil {
		t.Fatalf("missing updated micro block before rewrite")
	}
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}

	stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{TargetPostingsPerBlock: 32})
	if err != nil {
		_ = snap.Close()
		t.Fatalf("RewriteTextIndex: %v", err)
	}
	if stats.PostingBlocksDeleted == 0 || stats.PostingBlocksWritten == 0 || stats.StalePostingsPurged == 0 {
		_ = snap.Close()
		t.Fatalf("rewrite stats=%+v want deleted/written/stale", stats)
	}
	withTextCatalog(t, d, "docs", func(current *backenddb.Snapshot, catalog *collectionCatalog) {
		if _, ok, err := collectionGetAppendAtCatalogRoot(current, catalog, rootName, oldMicroKey, nil); err != nil || ok {
			t.Fatalf("old micro key current ok=%v err=%v want unreachable", ok, err)
		}
	})
	oldCatalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil {
		_ = snap.Close()
		t.Fatalf("old catalog: %v", err)
	}
	if raw, ok, err := collectionGetAppendAtCatalogRoot(snap, oldCatalog, rootName, oldMicroKey, nil); err != nil || !ok || len(raw) == 0 {
		_ = snap.Close()
		t.Fatalf("old snapshot micro ok=%v len=%d err=%v want pinned old payload", ok, len(raw), err)
	}
	// Settle the activated rewrite publication before destructive maintenance
	// captures its recoverable-root capability. The open snapshot still pins the
	// old text-v2 root and is the retention boundary this test exercises.
	if err := d.Checkpoint(); err != nil {
		_ = snap.Close()
		t.Fatalf("Checkpoint rewritten text-v2 index with snapshot pinned: %v", err)
	}
	pinnedLeafGC, err := d.LeafGenerationGC(context.Background(), backenddb.LeafGenerationGCOptions{})
	if err != nil {
		_ = snap.Close()
		t.Fatalf("LeafGenerationGC while text-v2 snapshot pinned: %v", err)
	}
	if pinnedLeafGC.GenerationsDeleted != 0 || pinnedLeafGC.BytesDeleted != 0 {
		_ = snap.Close()
		t.Fatalf("LeafGenerationGC deleted pinned text-v2 roots: %+v", pinnedLeafGC)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snapshot close: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := d.ValueLogGC(context.Background(), backenddb.ValueLogGCOptions{}); err != nil {
		t.Fatalf("ValueLogGC: %v", err)
	}
	compactStats, err := d.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if !compactStats.FullyCompacted {
		t.Fatalf("CompactStorage left text-v2 maintenance debt after snapshot release: leaf_gc=%+v remaining=%+v phases=%+v", compactStats.LeafGenerationGC, compactStats.RemainingDebt, compactStats.Phases)
	}
	if got, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "updated", TopK: 10, ResultMode: TextSearchResultModeScoreOnly}); err != nil || len(got.Results) != 8 {
		t.Fatalf("post-maintenance updated response=%+v err=%v want 8", got, err)
	}
	if stats, err := col.TextIndexStorageStats("lexical"); err != nil || stats.V2RewriteMergeState != TextIndexRewriteMergeStateCompacted || stats.V2PostingBlocks == 0 || stats.V2NormBlocks == 0 || stats.V2DocMapBlocks == 0 {
		t.Fatalf("post-maintenance storage stats=%+v err=%v want compacted live roots", stats, err)
	}
	if err := closeDB(); err != nil {
		t.Fatalf("close: %v", err)
	}
	reopened, closeReopened := openTextV2PostingBlockCompressedDB2625(t, dir)
	defer func() { _ = closeReopened() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection reopened: %v", err)
	}
	if got, err := reopenedCol.SearchText(TextSearchOptions{IndexName: "lexical", Query: "updated", TopK: 10, ResultMode: TextSearchResultModeScoreOnly}); err != nil || len(got.Results) != 8 {
		t.Fatalf("reopened updated response=%+v err=%v want 8", got, err)
	}
}

func TestTextV2CoexistenceAndDefaultSelection2630(t *testing.T) {
	d := openTextV2TestDB(t, t.TempDir(), false)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{[]byte(`{"body":"refund policy"}`), []byte(`{"body":"shipping policy"}`)}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical_v1", Version: TextIndexVersion("v1"), Fields: []TextIndexField{{Field: "body"}}}); err == nil {
		t.Fatalf("CreateTextIndex retired v1: expected error")
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical_v2", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
		t.Fatalf("CreateTextIndex explicit v2: %v", err)
	}
	v2Status, err := col.TextIndexStatus("lexical_v2")
	if err != nil {
		t.Fatalf("TextIndexStatus v2: %v", err)
	}
	if v2Status.Version != TextIndexVersionV2 || !v2Status.Ready || v2Status.RewriteMergeState != TextIndexRewriteMergeStateReady || !slicesEqualStrings(v2Status.ActiveRootNames, collectionTextV2RootNames("docs", "lexical_v2")) {
		t.Fatalf("v2 status=%+v want explicit v2 roots", v2Status)
	}
	v2, err := col.SearchText(TextSearchOptions{IndexName: "lexical_v2", Query: "refund", TopK: 10, ResultMode: TextSearchResultModeScoreOnly})
	if err != nil {
		t.Fatalf("SearchText v2: %v", err)
	}
	if len(v2.Results) != 1 || !bytes.Equal(v2.Results[0].DocumentID, []byte("d1")) {
		t.Fatalf("v2=%+v want refund doc d1", v2.Results)
	}
	if v2.Stats.TextStateLookups != 0 || v2.Stats.DocumentsFetched != 0 || v2.Stats.TextMatchDetailsBuilt != 0 {
		t.Fatalf("v2 stats=%+v want score-only zero-doc/no-state", v2.Stats)
	}
}

func BenchmarkTextV2RewriteMerge2630(b *testing.B) {
	docsN := textV2ContractEnvInt2623("TREEDB_TEXT_V2_REWRITE_DOCS", 512)
	if docsN < 32 {
		docsN = 32
	}
	updates := docsN / 8
	deletes := docsN / 16
	b.ReportAllocs()
	b.ReportMetric(float64(docsN), "docs/op")
	var last TextIndexRewriteStats
	b.ResetTimer()
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		d, err := backenddb.Open(backenddb.Options{Dir: b.TempDir(), DisableBackgroundPrune: true})
		if err != nil {
			b.Fatalf("open db: %v", err)
		}
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		ids := make([][]byte, docsN)
		docs := make([][]byte, docsN)
		for j := range ids {
			ids[j] = []byte(fmt.Sprintf("doc-%06d-%d", j, i))
			docs[j] = []byte(fmt.Sprintf(`{"body":"refund common policy token%d"}`, j%31))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		if _, _, err := col.CreateTextIndex(TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}); err != nil {
			b.Fatalf("CreateTextIndex: %v", err)
		}
		for j := 0; j < updates; j++ {
			id := append([]byte(nil), ids[j]...)
			if _, _, err := col.Update(id, func([]byte) ([]byte, bool, error) {
				return []byte(`{"body":"updated common policy"}`), true, nil
			}); err != nil {
				b.Fatalf("Update: %v", err)
			}
		}
		deleteIDs := make([][]byte, deletes)
		for j := 0; j < deletes; j++ {
			deleteIDs[j] = ids[updates+j]
		}
		if deleted, err := col.DeleteBatch(deleteIDs); err != nil || deleted != deletes {
			b.Fatalf("DeleteBatch deleted=%d err=%v", deleted, err)
		}
		b.StartTimer()
		stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
		b.StopTimer()
		if err != nil {
			b.Fatalf("RewriteTextIndex: %v", err)
		}
		last = stats
		_ = d.Close()
	}
	b.ReportMetric(float64(last.PostingBlocksRead), "posting_blocks_read/op")
	b.ReportMetric(float64(last.PostingBlocksWritten), "posting_blocks_written/op")
	b.ReportMetric(float64(last.PostingBlocksDeleted), "posting_blocks_deleted/op")
	b.ReportMetric(float64(last.StalePostingsPurged), "stale_postings_purged/op")
	b.ReportMetric(float64(last.TombstoneDocIDEntriesPurged), "tombstones_purged/op")
}

func firstTextV2PostingBlockKeyForKind2630(t *testing.T, d *backenddb.DB, collection, rootName, term string, kind textV2PostingBlockKind) []byte {
	t.Helper()
	var out []byte
	withTextCatalog(t, d, collection, func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		if err := scanTextV2PostingBlocksForTerm(snap, catalog, rootName, term, func(key textV2PostingBlockKey, _ textV2PostingBlockSummary, scanner *textV2PostingBlockEntryScanner) error {
			if scanner.block.Kind == kind && out == nil {
				out = encodeTextV2PostingBlockKey(key.Term, key.BlockStart, key.BlockID)
			}
			return nil
		}); err != nil {
			t.Fatalf("scan posting blocks for %q kind %s: %v", term, kind, err)
		}
	})
	return out
}

func textSearchResultIDs2630(response TextSearchResponse) []string {
	ids := make([]string, 0, len(response.Results))
	for _, result := range response.Results {
		ids = append(ids, string(result.DocumentID))
	}
	return ids
}

func mutateTextRootKeysForRewriteTest(t *testing.T, d *backenddb.DB, collection, rootName string, set map[string][]byte, del [][]byte) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("snapshot nil")
	}
	catalog, err := loadCollectionCatalog(snap, collection)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("load catalog: %v", err)
	}
	baseRoot := catalog.rootID(rootName)
	policy, err := collectionRootStoragePolicyForDB(d, catalog.meta, rootName)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("root policy: %v", err)
	}
	_ = snap.Close()
	table := newCollectionRunTable(len(set) + len(del))
	for k, v := range set {
		table.SetSteal([]byte(k), bytes.Clone(v))
	}
	for _, k := range del {
		table.DeleteSteal(bytes.Clone(k))
	}
	table.Freeze()
	defer resetCollectionTables([]memtable.Table{table})
	publishTables, cleanupPointerized, err := pointerizeCollectionRootDeltaTables(d, catalog.meta, []string{rootName}, []memtable.Table{table})
	if err != nil {
		t.Fatalf("pointerize root mutation: %v", err)
	}
	defer cleanupPointerized()
	iter := publishTables[0].NewIterator(nil, nil)
	defer func() { _ = iter.Close() }()
	ordered := []backenddb.OrderedRootDeltaPublishInput{{BaseRoot: baseRoot, Iter: iter, StoragePolicy: policy}}
	_, rootIDs, err := d.PublishOrderedRootDeltaGroupWithSystemBuilder(ordered, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		if len(rootIDs) != 1 {
			return nil, fmt.Errorf("unexpected root ids %d", len(rootIDs))
		}
		current := d.AcquireSnapshot()
		if current == nil {
			return nil, backenddb.ErrClosed
		}
		defer func() { _ = current.Close() }()
		return buildSystemTargetIterator(current, map[string][]byte{systemCollectionRootKey(rootName): encodeRootID(rootIDs[0])})
	})
	if err != nil {
		t.Fatalf("publish root mutation: %v", err)
	}
	if len(rootIDs) != 1 {
		t.Fatalf("rootIDs=%d want 1", len(rootIDs))
	}
}

func TestTextV2RewriteRejectsNonCanonicalPostingBlockKey(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"body":"alpha"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	rootName := collectionTextV2PostingBlocksRootName("docs", "lexical")
	canonicalKey := encodeTextV2PostingBlockKey("alpha", 1, 1)
	var rawBlock []byte
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		var ok bool
		var err error
		rawBlock, ok, err = collectionGetAppendAtCatalogRoot(snap, catalog, rootName, canonicalKey, nil)
		if err != nil || !ok {
			t.Fatalf("get canonical posting block ok=%v err=%v", ok, err)
		}
	})

	// Encode len("alpha")=5 using a non-canonical 2-byte uvarint (0x85, 0x00).
	nonCanonicalKey := make([]byte, 0, 2+2+len("alpha")+16)
	nonCanonicalKey = append(nonCanonicalKey, textV2KeyVersion, textV2KeyKindPostingBlock, 0x85, 0x00)
	nonCanonicalKey = append(nonCanonicalKey, "alpha"...)
	var suffix [16]byte
	binary.BigEndian.PutUint64(suffix[0:8], 1)
	binary.BigEndian.PutUint64(suffix[8:16], 1)
	nonCanonicalKey = append(nonCanonicalKey, suffix[:]...)

	mutateTextRootKeysForRewriteTest(t, d, "docs", rootName, map[string][]byte{string(nonCanonicalKey): rawBlock}, [][]byte{canonicalKey})

	_, err = col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
	if !errors.Is(err, ErrTextIndexStorageCorrupt) || !strings.Contains(err.Error(), "non-canonical text-v2 posting block key") {
		t.Fatalf("RewriteTextIndex err=%v want ErrTextIndexStorageCorrupt with non-canonical posting block key", err)
	}
}

func TestTextV2RewriteBlockCacheBoundedLRUParityLegacyAndNative(t *testing.T) {
	const docsN = 300 // spans 3 norm/docmap blocks (128 docs/block)
	// 8 KiB holds 2 decoded validity blocks (~3.1 KiB each: 1 norm + 1 docMap)
	// while forcing LRU evictions across the 6 total blocks (~18.8 KiB).
	const smallCapBytes = 8192

	runMode := func(t *testing.T, native bool, cacheCap int) (TextIndexRewriteStats, TextIndexStorageStats, []string, *textV2RewriteBlockCache) {
		t.Helper()
		dir := t.TempDir()
		var manager *CollectionManager
		var closeOwner func() error
		var budget nativeHNSWAdmissionBudget
		t.Cleanup(func() {
			if manager != nil {
				if err := manager.Close(); err != nil {
					t.Errorf("manager.Close: %v", err)
				}
			}
			if closeOwner != nil {
				if err := closeOwner(); err != nil {
					t.Errorf("closeOwner: %v", err)
				}
			}
			if budget != nil {
				if s := budget.Stats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
					t.Errorf("native budget leaked on close: %+v", s)
				}
			}
		})

		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
		opts.MemtableMode = "cow_btree"
		limits := treedb.DefaultCOWMemtableLimits()
		limits.MaxInFlightBytes = 256 << 20
		limits.MaxGenerationBytes = 256 << 20
		limits.MaxTotalBytes = 512 << 20
		limits.MaxRetiredBytes = 512 << 20
		opts.COWMemtableLimits = limits
		opts.DisableBackgroundPrune = true
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		if native {
			d, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			closeOwner = d.Close
			b, err := d.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			manager = NewCollectionManager(b)
			cut, err := b.CaptureNativeSemanticState()
			if err != nil {
				t.Fatalf("CaptureNativeSemanticState: %v", err)
			}
			budget = cut.NativeAllocator().(nativeHNSWAdmissionBudget)
			if err := cut.Close(); err != nil {
				t.Fatalf("cut.Close: %v", err)
			}
		} else {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			manager = NewCollectionManager(d)
			closeOwner = cleanup
		}

		if _, err := manager.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := manager.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		ids := make([][]byte, docsN)
		docs := make([][]byte, docsN)
		for i := 0; i < docsN; i++ {
			ids[i] = []byte(fmt.Sprintf("d-%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"title":"mod%d","body":"shared refund bucket%d"}`, i%2, i%3))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		// Update docs across multiple blocks and delete a few so rewrite processes
		// both unchanged sealed terms and stale/micro/tombstoned terms.
		for _, idx := range []int{0, 130, 260} {
			if _, _, err := col.Update(ids[idx], func([]byte) ([]byte, bool, error) {
				return []byte(`{"title":"revised","body":"shared updated"}`), true, nil
			}); err != nil {
				t.Fatalf("Update[%d]: %v", idx, err)
			}
		}
		if deleted, err := col.DeleteBatch([][]byte{ids[1], ids[131], ids[261]}); err != nil || deleted != 3 {
			t.Fatalf("DeleteBatch deleted=%d err=%v", deleted, err)
		}
		if _, err := col.Insert([]byte("d-new"), []byte(`{"title":"added","body":"shared refund fresh"}`)); err != nil {
			t.Fatalf("Insert new: %v", err)
		}

		var captured *textV2RewriteBlockCache
		restore := setTextV2RewriteBlockCacheTestHook(cacheCap, func(c *textV2RewriteBlockCache) {
			captured = c
		})
		defer restore()

		rwStats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
		if err != nil {
			t.Fatalf("RewriteTextIndex(cap=%d): %v", cacheCap, err)
		}
		afterStorage, err := col.TextIndexStorageStats("lexical")
		if err != nil {
			t.Fatalf("TextIndexStorageStats: %v", err)
		}
		resp, err := col.SearchText(TextSearchOptions{
			IndexName:  "lexical",
			Query:      "refund",
			TopK:       docsN + 10,
			ResultMode: TextSearchResultModeScoreOnly,
		})
		if err != nil {
			t.Fatalf("SearchText: %v", err)
		}
		return rwStats, afterStorage, textSearchResultIDs2630(resp), captured
	}

	for _, native := range []bool{false, true} {
		modeName := "legacy"
		if native {
			modeName = "native"
		}
		t.Run(modeName, func(t *testing.T) {
			uncappedRW, uncappedStorage, uncappedIDs, uncappedCache := runMode(t, native, 0)
			if uncappedCache == nil {
				t.Fatal("expected rewrite block cache to be instantiated")
			}
			if uncappedCache.peakBytes > textV2RewriteBlockCacheDefaultMaxBytes || uncappedCache.retainedBytes > textV2RewriteBlockCacheDefaultMaxBytes {
				t.Fatalf("default cache exceeded 8 MiB: peak=%d retained=%d", uncappedCache.peakBytes, uncappedCache.retainedBytes)
			}

			cappedRW, cappedStorage, cappedIDs, cappedCache := runMode(t, native, smallCapBytes)
			if cappedCache == nil {
				t.Fatal("expected capped rewrite block cache to be instantiated")
			}
			if cappedCache.peakBytes > smallCapBytes || cappedCache.retainedBytes > smallCapBytes {
				t.Fatalf("capped cache exceeded %d bytes: peak=%d retained=%d", smallCapBytes, cappedCache.peakBytes, cappedCache.retainedBytes)
			}
			if cappedCache.evictions == 0 {
				t.Fatalf("expected LRU evictions under %d-byte cap, got evictions=0 (peak=%d misses=%d)", smallCapBytes, cappedCache.peakBytes, cappedCache.misses)
			}
			if cappedCache.hits == 0 {
				t.Fatalf("expected cache hits under %d-byte cap, got hits=0", smallCapBytes)
			}
			if cappedRW != uncappedRW {
				t.Fatalf("rewrite stats mismatch capped=%+v uncapped=%+v", cappedRW, uncappedRW)
			}
			if cappedStorage != uncappedStorage {
				t.Fatalf("storage stats mismatch capped=%+v uncapped=%+v", cappedStorage, uncappedStorage)
			}
			if !reflect.DeepEqual(cappedIDs, uncappedIDs) {
				t.Fatalf("search result IDs mismatch capped=%d uncapped=%d", len(cappedIDs), len(uncappedIDs))
			}

			// Ultra-small cap smaller than a single block must retain 0 bytes yet
			// still produce identical rewrite outcomes on both legacy and native.
			tinyRW, tinyStorage, tinyIDs, tinyCache := runMode(t, native, 64)
			if tinyCache == nil {
				t.Fatal("expected tiny rewrite block cache to be instantiated")
			}
			if tinyCache.peakBytes != 0 || tinyCache.retainedBytes != 0 {
				t.Fatalf("tiny cap (64B) retained bytes: peak=%d retained=%d want 0", tinyCache.peakBytes, tinyCache.retainedBytes)
			}
			if tinyRW != uncappedRW || tinyStorage != uncappedStorage || !reflect.DeepEqual(tinyIDs, uncappedIDs) {
				t.Fatalf("tiny cap mismatch rw=%+v storage=%+v ids=%d", tinyRW, tinyStorage, len(tinyIDs))
			}
		})
	}
}

func TestTextV2RewriteBlockCacheNativeRepeatedReloadsUnderTightCOWBudget(t *testing.T) {
	const docsN = 384 // 3 full norm/docmap blocks (128 docs/block)
	const tightHeadroomBytes = uint64(32 << 20)

	for _, tc := range []struct {
		name             string
		cacheCap         int
		wantMinEvictions uint64
		wantMaxRetained  int
	}{
		{
			name:             "lru_8k_repeated_reloads",
			cacheCap:         8192,
			wantMinEvictions: 20,
			wantMaxRetained:  8192,
		},
		{
			name:             "uncached_64b_repeated_reloads",
			cacheCap:         64,
			wantMinEvictions: 0,
			wantMaxRetained:  0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
			opts.MemtableMode = "cow_btree"
			limits := treedb.DefaultCOWMemtableLimits()
			limits.MaxInFlightBytes = 128 << 20
			limits.MaxGenerationBytes = 128 << 20
			limits.MaxTotalBytes = 256 << 20
			limits.MaxRetiredBytes = 256 << 20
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
			ids := make([][]byte, docsN)
			docs := make([][]byte, docsN)
			for i := 0; i < docsN; i++ {
				ids[i] = []byte(fmt.Sprintf("repo/pkg%02d/file_%04d.go", i%8, i))
				docs[i] = []byte(fmt.Sprintf(`{"title":"mod%02d","body":"shared refund bucket%02d lane%02d"}`, i%8, i%16, i%12))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			def := TextIndexDefinition{
				Name:    "lexical",
				Version: TextIndexVersionV2,
				Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
			}
			if _, _, err := col.CreateTextIndex(def); err != nil {
				t.Fatalf("CreateTextIndex: %v", err)
			}
			// Introduce 1 small update so rewrite scans all ~38 terms across all 3
			// norm/docmap blocks, forcing >100 cache evictions and reloads.
			if _, _, err := col.Update(ids[0], func([]byte) ([]byte, bool, error) {
				return []byte(`{"title":"revised","body":"shared updated"}`), true, nil
			}); err != nil {
				t.Fatalf("Update: %v", err)
			}

			// Pin COW headroom down to tightHeadroomBytes while RewriteTextIndex runs.
			if err := b.JoinNativeSemanticCleanup(); err != nil {
				t.Fatalf("JoinNativeSemanticCleanup: %v", err)
			}
			capCut, err := b.CaptureNativeSemanticState()
			if err != nil {
				t.Fatalf("CaptureNativeSemanticState: %v", err)
			}
			blocker, err := capCut.NativeAllocator().AdmitNativeBytes(0)
			if err != nil {
				_ = capCut.Close()
				t.Fatalf("AdmitNativeBytes: %v", err)
			}
			_ = capCut.Close()
			beforeStats := budget.Stats()
			avail := budget.Limits().MaxInFlightBytes - beforeStats.ReservedBytes
			if avail > tightHeadroomBytes {
				if err := blocker.Resize(avail - tightHeadroomBytes); err != nil {
					blocker.Close()
					t.Fatalf("blocker.Resize: %v", err)
				}
			}

			var captured *textV2RewriteBlockCache
			restore := setTextV2RewriteBlockCacheTestHook(tc.cacheCap, func(c *textV2RewriteBlockCache) {
				captured = c
			})
			rwStats, rwErr := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
			restore()
			blocker.Close()

			if rwErr != nil {
				t.Fatalf("RewriteTextIndex under tight %d MiB COW headroom failed: %v", tightHeadroomBytes>>20, rwErr)
			}
			if rwStats.Noop || rwStats.TermsRewritten == 0 || rwStats.StalePostingsPurged == 0 {
				t.Fatalf("unexpected rewrite stats: %+v", rwStats)
			}
			if captured == nil {
				t.Fatal("expected rewrite block cache to be instantiated")
			}
			if captured.peakBytes > tc.wantMaxRetained {
				t.Fatalf("cache peakBytes=%d want <= %d", captured.peakBytes, tc.wantMaxRetained)
			}
			if captured.evictions < tc.wantMinEvictions {
				t.Fatalf("cache evictions=%d want >= %d (misses=%d)", captured.evictions, tc.wantMinEvictions, captured.misses)
			}
			if captured.misses < 60 {
				t.Fatalf("expected >= 60 reloads to stress cache eviction, got misses=%d", captured.misses)
			}
			if captured.liveCharge != 0 || captured.srcCharge != 0 || captured.slotCharge != 0 || captured.nodeCharge != 0 || captured.transientCharge != 0 || captured.slots != nil || captured.nodes != nil || captured.cowLease != nil {
				t.Fatalf("cache COW lease not cleanly released on rewrite exit: live=%d src=%d slot=%d node=%d transient=%d slots=%v nodes=%v lease=%v", captured.liveCharge, captured.srcCharge, captured.slotCharge, captured.nodeCharge, captured.transientCharge, captured.slots != nil, captured.nodes != nil, captured.cowLease)
			}
			// Peak COW charge must stay tightly bounded by cache cap + 1 block + 1
			// temporary source buffer + map backing, NEVER accumulating across reloads.
			maxExpectedCowBytes := uint64(tc.wantMaxRetained) + (64 << 10)
			if captured.peakCowBytes == 0 || captured.peakCowBytes > maxExpectedCowBytes {
				t.Fatalf("cache peakCowBytes=%d want in (0, %d] across %d reloads", captured.peakCowBytes, maxExpectedCowBytes, captured.misses)
			}
		})
	}
}

type observeDoneContext struct {
	context.Context
	onDone func()
}

func (c *observeDoneContext) Done() <-chan struct{} {
	if c.onDone != nil {
		c.onDone()
	}
	return c.Context.Done()
}

func TestTextV2RewriteBlockCacheReleasedBeforePostScanCleanupAndTombstonePurge(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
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
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2"), []byte("d3")},
		[][]byte{[]byte(`{"body":"alpha common"}`), []byte(`{"body":"beta common"}`), []byte(`{"body":"gamma common"}`)},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if err := col.Delete([]byte("d2")); err != nil {
		t.Fatalf("Delete d2: %v", err)
	}

	var captured *textV2RewriteBlockCache
	restore := setTextV2RewriteBlockCacheTestHook(0, func(c *textV2RewriteBlockCache) {
		captured = c
	})
	defer restore()

	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sawActiveDuringScan bool
	var sawClosedBeforeReturn int
	obsCtx := &observeDoneContext{
		Context: baseCtx,
		onDone: func() {
			if captured == nil {
				return
			}
			if captured.cowLease != nil && captured.liveCharge > 0 {
				sawActiveDuringScan = true
			} else if sawActiveDuringScan && captured.cowLease == nil && captured.slots == nil && captured.nodes == nil && captured.liveCharge == 0 && captured.slotCharge == 0 && captured.nodeCharge == 0 {
				sawClosedBeforeReturn++
			}
		},
	}

	rwStats, _, _, err := col.nativeRewriteTextIndex(obsCtx, "lexical", textV2RewriteRunOptions{})
	if err != nil {
		t.Fatalf("nativeRewriteTextIndex: %v", err)
	}
	if rwStats.Noop || rwStats.TombstoneDocIDEntriesPurged != 1 {
		t.Fatalf("unexpected rewrite stats: %+v", rwStats)
	}
	if !sawActiveDuringScan {
		t.Fatal("expected cache lease to be active with liveCharge > 0 during posting scan")
	}
	if sawClosedBeforeReturn == 0 {
		t.Fatal("expected cache.close() to release cowLease and nil cache map BEFORE post-scan tombstone purge")
	}
}

func TestTextV2RewriteBlockCacheMapBackingRetainedAcrossSingleEvictions(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	budget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	defer budget.Close()

	baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
	lease, err := budget.AdmitNativeBytes(baseCharge)
	if err != nil {
		t.Fatalf("AdmitNativeBytes: %v", err)
	}
	cache := &textV2RewriteBlockCache{
		maxBytes:     textV2RewriteBlockCacheDefaultMaxBytes,
		cowLease:     lease,
		baseCharge:   baseCharge,
		peakCowBytes: baseCharge,
	}
	defer cache.close()

	insertBlock := func(blockStart uint64, entriesN int) uint64 {
		t.Helper()
		cowBytes, err := cache.reserveDecoded(entriesN)
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", blockStart, err)
		}
		entries := make([]textV2RewriteValidityEntry, entriesN)
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: blockStart}
		decoded := textV2RewriteDecodedBlock{
			blockStart: blockStart,
			blockSize:  textV2DefaultNormBlockSize,
			fieldCount: 1,
			entries:    entries,
			cowBytes:   cowBytes,
		}
		cached, err := cache.put(key, decoded)
		if err != nil || !cached {
			t.Fatalf("put(%d) cached=%v err=%v", blockStart, cached, err)
		}
		return cowBytes
	}

	// Insert 10 blocks so slots/nodes grow past the initial 8-slot tier.
	var firstCow uint64
	for i := 0; i < 10; i++ {
		c := insertBlock(uint64(i*128+1), 64)
		if i == 0 {
			firstCow = c
		}
	}
	wantSlotCharge := memtable.COWAllocationCharge(uint64(cap(cache.slots)) * uint64(unsafe.Sizeof(int32(0))))
	wantNodeCharge := memtable.COWAllocationCharge(uint64(cap(cache.nodes)) * uint64(unsafe.Sizeof(textV2RewriteCachedBlock{})))
	if len(cache.slots) < 16 || cap(cache.nodes) < 16 || cache.slotCharge != wantSlotCharge || cache.nodeCharge != wantNodeCharge || cache.transientCharge != 0 {
		t.Fatalf("after 10 inserts: slots=%d/%d nodes=%d/%d transient=%d", len(cache.slots), cache.slotCharge, cap(cache.nodes), cache.nodeCharge, cache.transientCharge)
	}

	// Single-entry eviction must refund ONLY the evicted block's liveCharge and
	// retain slotCharge + nodeCharge (backing slices remain allocated).
	reservedBefore := budget.Stats().ReservedBytes
	liveBefore := cache.liveCharge
	cache.evictTail()
	reservedAfter := budget.Stats().ReservedBytes
	if cache.slotCharge != wantSlotCharge || cache.nodeCharge != wantNodeCharge {
		t.Fatalf("single eviction altered index backing charge: slot=%d/%d node=%d/%d", cache.slotCharge, wantSlotCharge, cache.nodeCharge, wantNodeCharge)
	}
	if liveBefore-cache.liveCharge != firstCow {
		t.Fatalf("liveCharge delta=%d want %d", liveBefore-cache.liveCharge, firstCow)
	}
	if reservedBefore-reservedAfter != firstCow {
		t.Fatalf("budget ReservedBytes delta=%d want %d (index backing must stay charged)", reservedBefore-reservedAfter, firstCow)
	}

	// Replacing an existing key must also keep slotCharge + nodeCharge unchanged.
	insertBlock(uint64(1*128+1), 64)
	if cache.slotCharge != wantSlotCharge || cache.nodeCharge != wantNodeCharge {
		t.Fatalf("key replacement altered index backing charge: slot=%d/%d node=%d/%d", cache.slotCharge, wantSlotCharge, cache.nodeCharge, wantNodeCharge)
	}

	// Grow past 900 entries (crossing the 897 / 1,024 / 2,048 table boundaries)
	// and verify exact deterministic slice accounting with zero transient leak.
	for i := 10; i < 950; i++ {
		insertBlock(uint64(i*128+1), 4)
	}
	wantSlotCharge = memtable.COWAllocationCharge(uint64(cap(cache.slots)) * uint64(unsafe.Sizeof(int32(0))))
	wantNodeCharge = memtable.COWAllocationCharge(uint64(cap(cache.nodes)) * uint64(unsafe.Sizeof(textV2RewriteCachedBlock{})))
	if len(cache.slots) < 2048 || cache.slotCharge != wantSlotCharge || cache.nodeCharge != wantNodeCharge || cache.transientCharge != 0 {
		t.Fatalf("after 950 inserts: slots=%d slotCharge=%d/%d nodeCharge=%d/%d transient=%d", len(cache.slots), cache.slotCharge, wantSlotCharge, cache.nodeCharge, wantNodeCharge, cache.transientCharge)
	}
	if cache.retainedBytes != cache.entryRetainedBytes+cache.indexBytes()+cache.scratchBytes() {
		t.Fatalf("retainedBytes=%d want %d", cache.retainedBytes, cache.entryRetainedBytes+cache.indexBytes()+cache.scratchBytes())
	}

	// Draining via reclaimAll drops cache.slots/nodes = nil and refunds index + live charges.
	reservedBeforeDrain := budget.Stats().ReservedBytes
	expectedDrainRefund := cache.liveCharge + cache.slotCharge + cache.nodeCharge
	if !cache.reclaimAll() {
		t.Fatal("expected reclaimAll() to return true")
	}
	if cache.slots != nil || cache.nodes != nil || cache.slotCharge != 0 || cache.nodeCharge != 0 || cache.liveCharge != 0 || cache.retainedBytes != 0 {
		t.Fatalf("after reclaimAll: slots=%v nodes=%v slotCharge=%d nodeCharge=%d liveCharge=%d retained=%d", cache.slots != nil, cache.nodes != nil, cache.slotCharge, cache.nodeCharge, cache.liveCharge, cache.retainedBytes)
	}
	if reservedBeforeDrain-budget.Stats().ReservedBytes != expectedDrainRefund {
		t.Fatalf("drain ReservedBytes delta=%d want %d", reservedBeforeDrain-budget.Stats().ReservedBytes, expectedDrainRefund)
	}

	cache.close()
	if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
		t.Fatalf("after close: budget=%+v want 0 reserved / 0 leases", s)
	}
}

func TestTextV2RewriteBlockCacheSteadyReplacementAt75PercentLoadNoRebuild(t *testing.T) {
	for _, tc := range []struct {
		name      string
		slotCount int
		liveCap   int // exact 75% of slotCount
	}{
		{name: "12_in_16", slotCount: 16, liveCap: 12},
		{name: "24_in_32", slotCount: 32, liveCap: 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limits := memtable.DefaultCOWLimits()
			budget, err := memtable.NewCOWBudget(limits)
			if err != nil {
				t.Fatalf("NewCOWBudget: %v", err)
			}
			defer budget.Close()

			const entriesPerBlock = 16
			blockEntryBytes := entriesPerBlock * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
			indexBytes := tc.slotCount*int(unsafe.Sizeof(int32(0))) +
				tc.slotCount*int(unsafe.Sizeof(textV2RewriteCachedBlock{}))
			exactMaxBytes := indexBytes + tc.liveCap*blockEntryBytes

			baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
			lease, err := budget.AdmitNativeBytes(baseCharge)
			if err != nil {
				t.Fatalf("AdmitNativeBytes: %v", err)
			}
			cache := &textV2RewriteBlockCache{
				maxBytes:     exactMaxBytes,
				cowLease:     lease,
				baseCharge:   baseCharge,
				peakCowBytes: baseCharge,
			}
			defer cache.close()

			keyFor := func(seq int) textV2RewriteBlockKey {
				kind := textV2RewriteBlockKindNorm
				if seq%2 == 1 {
					kind = textV2RewriteBlockKindDocMap
				}
				return textV2RewriteBlockKey{
					kind:       kind,
					blockStart: uint64(seq)*128 + 1,
				}
			}

			insertSeq := func(seq int) {
				t.Helper()
				cowBytes, err := cache.reserveDecoded(entriesPerBlock)
				if err != nil {
					t.Fatalf("reserveDecoded(%d): %v", seq, err)
				}
				entries := make([]textV2RewriteValidityEntry, entriesPerBlock)
				entries[0] = textV2RewriteValidityEntry{Ordinal: uint64(seq + 1), Generation: 1}
				cached, err := cache.put(keyFor(seq), textV2RewriteDecodedBlock{
					blockStart: keyFor(seq).blockStart,
					blockSize:  textV2DefaultNormBlockSize,
					fieldCount: 1,
					entries:    entries,
					cowBytes:   cowBytes,
				})
				if err != nil || !cached {
					t.Fatalf("put(%d) cached=%v err=%v", seq, cached, err)
				}
			}

			// Fill to exact 75% live load (liveCap entries in slotCount slots).
			for seq := 0; seq < tc.liveCap; seq++ {
				insertSeq(seq)
			}
			if cache.count != tc.liveCap || len(cache.slots) != tc.slotCount || cap(cache.nodes) != tc.slotCount {
				t.Fatalf("warmup state: count=%d slots=%d nodesCap=%d want %d/%d/%d",
					cache.count, len(cache.slots), cap(cache.nodes), tc.liveCap, tc.slotCount, tc.slotCount)
			}

			origSlotsPtr := &cache.slots[0]
			origNodesPtr := &cache.nodes[0]
			origSlotCharge := cache.slotCharge
			origNodeCharge := cache.nodeCharge
			oneBlockCow := memtable.COWAllocationCharge(uint64(blockEntryBytes))
			steadyCow := cache.baseCharge + cache.slotCharge + cache.nodeCharge + cache.liveCharge
			cache.peakCowBytes = steadyCow
			evictionsBefore := cache.evictions

			// Perform 250 steady-state miss replacements at exact 75% load.
			const replacements = 250
			for seq := tc.liveCap; seq < tc.liveCap+replacements; seq++ {
				insertSeq(seq)

				if len(cache.slots) != tc.slotCount || &cache.slots[0] != origSlotsPtr {
					t.Fatalf("step %d: slots rebuilt/reallocated (len=%d want %d)", seq, len(cache.slots), tc.slotCount)
				}
				if cap(cache.nodes) != tc.slotCount || &cache.nodes[0] != origNodesPtr {
					t.Fatalf("step %d: nodes reallocated (cap=%d want %d)", seq, cap(cache.nodes), tc.slotCount)
				}
				if cache.count != tc.liveCap {
					t.Fatalf("step %d: count=%d want %d", seq, cache.count, tc.liveCap)
				}
				curCow := cache.baseCharge + cache.slotCharge + cache.nodeCharge + cache.liveCharge
				if cache.transientCharge != 0 || cache.slotCharge != origSlotCharge || cache.nodeCharge != origNodeCharge ||
					curCow != steadyCow || cache.peakCowBytes > steadyCow+oneBlockCow {
					t.Fatalf("step %d: unexpected transient/growth COW charge: transient=%d curCow=%d peakCow=%d steady=%d oneBlock=%d",
						seq, cache.transientCharge, curCow, cache.peakCowBytes, steadyCow, oneBlockCow)
				}
				for idx, v := range cache.slots {
					if v < 0 {
						t.Fatalf("step %d: unexpected tombstone at slot %d", seq, idx)
					}
				}
				// Verify every surviving live entry is still findable across probe chains
				// (including wrap-around chains) and the evicted key is absent.
				evictedSeq := seq - tc.liveCap
				if _, _, found := cache.lookup(keyFor(evictedSeq)); found {
					t.Fatalf("step %d: evicted key seq=%d still found in slots", seq, evictedSeq)
				}
				for liveSeq := evictedSeq + 1; liveSeq <= seq; liveSeq++ {
					k := keyFor(liveSeq)
					_, h, found := cache.lookup(k)
					if !found || h <= 0 || !cache.nodes[h-1].live || cache.nodes[h-1].key != k {
						t.Fatalf("step %d: live key seq=%d lost after backward-shift delete (found=%v h=%d)", seq, liveSeq, found, h)
					}
				}
			}
			if gotEvictions := cache.evictions - evictionsBefore; gotEvictions != replacements {
				t.Fatalf("evictions=%d want %d", gotEvictions, replacements)
			}

			cache.close()
			if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("after close: budget=%+v want 0 reserved / 0 leases", s)
			}
		})
	}
}

func TestTextV2RewriteBlockCacheScanResistantCyclicWorkingSetOverCap(t *testing.T) {
	t.Run("cyclic_k_plus_1_and_working_set_shift", func(t *testing.T) {
		limits := memtable.DefaultCOWLimits()
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatalf("NewCOWBudget: %v", err)
		}
		defer budget.Close()

		const (
			entriesPerBlock = 128
			fitBlocks       = 4
			scanBlocks      = fitBlocks + 1
			passes          = 6
		)
		blockBytes := entriesPerBlock * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
		maxBytes := textV2RewriteBlockCacheMinIndexBytes() + fitBlocks*blockBytes

		baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
		lease, err := budget.AdmitNativeBytes(baseCharge)
		if err != nil {
			t.Fatalf("AdmitNativeBytes: %v", err)
		}
		cache := &textV2RewriteBlockCache{
			maxBytes:     maxBytes,
			cowLease:     lease,
			baseCharge:   baseCharge,
			peakCowBytes: baseCharge,
		}
		defer cache.close()

		lookupOrLoad := func(key textV2RewriteBlockKey) bool {
			t.Helper()
			candFreq := cache.noteAccess(key)
			if _, h, ok := cache.lookup(key); ok {
				cache.hits++
				cache.moveToFrontHandle(h)
				return true
			}
			cache.misses++
			cowBytes, err := cache.reserveDecoded(entriesPerBlock)
			if err != nil {
				t.Fatalf("reserveDecoded(%+v): %v", key, err)
			}
			cached, err := cache.putWithFreq(key, textV2RewriteDecodedBlock{
				blockStart: key.blockStart,
				blockSize:  textV2DefaultNormBlockSize,
				fieldCount: 1,
				entries:    make([]textV2RewriteValidityEntry, entriesPerBlock),
				cowBytes:   cowBytes,
			}, candFreq)
			if err != nil {
				cache.releaseDecoded(cowBytes)
				t.Fatalf("putWithFreq(%+v): %v", key, err)
			}
			if !cached {
				cache.releaseDecoded(cowBytes)
			}
			if cache.retainedBytes > maxBytes || cache.peakBytes > maxBytes {
				t.Fatalf("cap exceeded: retained=%d peak=%d max=%d", cache.retainedBytes, cache.peakBytes, maxBytes)
			}
			return false
		}

		// Pass 1 (cold fill): B0..B3 admitted, B4 bypassed without evicting B0.
		for i := 0; i < scanBlocks; i++ {
			lookupOrLoad(textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*128 + 1)})
		}
		if cache.count != fitBlocks {
			t.Fatalf("after cold pass: count=%d want %d", cache.count, fitBlocks)
		}
		if cache.bypasses == 0 {
			t.Fatal("expected B4 to bypass on cold pass rather than thrashing B0")
		}

		// Passes 2..6 (5 warm passes over 5 blocks = 25 lookups; optimal 4/5 = 20 hits).
		warmHits := 0
		for p := 1; p < passes; p++ {
			for i := 0; i < scanBlocks; i++ {
				if lookupOrLoad(textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*128 + 1)}) {
					warmHits++
				}
			}
		}
		if warmHits < 16 {
			t.Fatalf("warmHits=%d out of %d warm lookups (want >= 16; pure LRU gets 0)", warmHits, (passes-1)*scanBlocks)
		}
		if cache.retainedBytes > maxBytes || cache.peakBytes > maxBytes {
			t.Fatalf("cap exceeded after cyclic scan: retained=%d peak=%d max=%d", cache.retainedBytes, cache.peakBytes, maxBytes)
		}

		// Working-set shift: repeatedly scanning a new hot 4-block set C0..C3
		// must smoothly promote C0..C3 once their frequency overtakes B0..B3.
		for p := 0; p < passes+2; p++ {
			for i := 0; i < fitBlocks; i++ {
				lookupOrLoad(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: uint64((100+i)*128 + 1)})
			}
		}
		shiftHits := 0
		for i := 0; i < fitBlocks; i++ {
			if lookupOrLoad(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: uint64((100+i)*128 + 1)}) {
				shiftHits++
			}
		}
		if shiftHits != fitBlocks {
			t.Fatalf("after working-set shift: hits=%d want %d", shiftHits, fitBlocks)
		}

		cache.close()
		if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("after close: budget=%+v want 0 reserved / 0 leases", s)
		}
	})

	for _, native := range []bool{false, true} {
		mode := "legacy"
		if native {
			mode = "native"
		}
		t.Run("end_to_end_"+mode, func(t *testing.T) {
			const docsN = 640 // 5 full norm blocks (128 docs/block)
			dir := t.TempDir()
			opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
			opts.MemtableMode = "cow_btree"
			opts.DisableBackgroundPrune = true
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1

			var manager *CollectionManager
			var closeOwner func() error
			var budget nativeHNSWAdmissionBudget
			t.Cleanup(func() {
				if manager != nil {
					if err := manager.Close(); err != nil {
						t.Errorf("manager.Close: %v", err)
					}
				}
				if closeOwner != nil {
					if err := closeOwner(); err != nil {
						t.Errorf("closeOwner: %v", err)
					}
				}
				if budget != nil {
					if s := budget.Stats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
						t.Errorf("native budget leaked on close: %+v", s)
					}
				}
			})

			var legacyDB *backenddb.DB
			if native {
				d, err := treedb.Open(opts)
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				closeOwner = d.Close
				b, err := d.NativeSemanticBackend()
				if err != nil {
					t.Fatalf("NativeSemanticBackend: %v", err)
				}
				manager = NewCollectionManager(b)
				cut, err := b.CaptureNativeSemanticState()
				if err != nil {
					t.Fatalf("CaptureNativeSemanticState: %v", err)
				}
				budget = cut.NativeAllocator().(nativeHNSWAdmissionBudget)
				if err := cut.Close(); err != nil {
					t.Fatalf("cut.Close: %v", err)
				}
			} else {
				d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
				if err != nil {
					t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
				}
				legacyDB = d
				manager = NewCollectionManager(d)
				closeOwner = cleanup
			}

			if _, err := manager.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := manager.OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ids := make([][]byte, docsN)
			docs := make([][]byte, docsN)
			for i := 0; i < docsN; i++ {
				ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
				docs[i] = []byte(`{"body":"cyclic"}`)
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
			if _, _, err := col.CreateTextIndex(def); err != nil {
				t.Fatalf("CreateTextIndex: %v", err)
			}

			// Size maxBytes to fit 4 norm blocks (4 * 3072 = 12288 B) + minIndex (608 B)
			// + ~2 KiB headroom for legacy rawScratch, strictly < 5 blocks (15360 + 608 = 15968 B).
			const cap4Blocks = 15000
			ordinals := []uint64{1, 129, 257, 385, 513}

			runScan := func(snap *backenddb.Snapshot, catalog *collectionCatalog, idxDef TextIndexDefinition) {
				searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
				if err != nil {
					t.Fatalf("newTextV2SearchContext: %v", err)
				}
				restore := setTextV2RewriteBlockCacheTestHook(cap4Blocks, nil)
				cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
				restore()
				if err != nil {
					t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
				}
				defer cache.close()

				// Pass 1 (cold fill).
				for _, ord := range ordinals {
					if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						t.Fatalf("cold normEntry(%d) ok=%v err=%v", ord, ok, err)
					}
				}
				hitsBeforeWarm := cache.hits
				// Passes 2..6 (5 warm passes x 5 blocks = 25 lookups).
				for p := 0; p < 5; p++ {
					for _, ord := range ordinals {
						if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
							t.Fatalf("warm pass %d normEntry(%d) ok=%v err=%v", p, ord, ok, err)
						}
					}
				}
				warmHits := cache.hits - hitsBeforeWarm
				if warmHits < 16 {
					t.Fatalf("%s warmHits=%d out of 25 (want >= 16; pure LRU gets 0)", mode, warmHits)
				}
				if cache.bypasses == 0 {
					t.Fatalf("%s expected scan-resistant bypasses > 0", mode)
				}
				if cache.retainedBytes > cap4Blocks || cache.peakBytes > cap4Blocks {
					t.Fatalf("%s cap exceeded: retained=%d peak=%d max=%d", mode, cache.retainedBytes, cache.peakBytes, cap4Blocks)
				}
			}

			if native {
				read, err := col.nativeJSON.Capture("docs")
				if err != nil {
					t.Fatalf("Capture: %v", err)
				}
				defer func() {
					if err := read.Close(); err != nil {
						t.Errorf("read.Close: %v", err)
					}
				}()
				wsLease, err := read.engine.allocator.AdmitNativeBytes(0)
				if err != nil {
					t.Fatalf("AdmitNativeBytes: %v", err)
				}
				defer wsLease.Close()
				var wsCharge uint64
				admit := func(n uint64) error {
					n = memtable.COWAllocationCharge(n)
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
				idxDef, _ := findTextIndex(read.meta.TextIndexes, "lexical")
				runScan(read.capture.Snapshot(), catalog, idxDef)
			} else {
				withTextCatalog(t, legacyDB, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
					idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
					runScan(snap, catalog, idxDef)
				})
			}
		})
	}
}

func TestTextV2RewriteBlockCacheReserveSourceSingleRounding(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 1 << 20
	limits.MaxGenerationBytes = 1 << 20
	limits.MaxTotalBytes = 2 << 20
	limits.MaxRetiredBytes = 2 << 20
	budget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	defer budget.Close()

	baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
	lease, err := budget.AdmitNativeBytes(baseCharge)
	if err != nil {
		t.Fatalf("AdmitNativeBytes: %v", err)
	}
	cache := &textV2RewriteBlockCache{
		maxBytes:     textV2RewriteBlockCacheDefaultMaxBytes,
		cowLease:     lease,
		baseCharge:   baseCharge,
		peakCowBytes: baseCharge,
	}
	defer cache.close()

	// Seed one cached block so a double-rounded charge would evict it (or fail).
	cowBytes, err := cache.reserveDecoded(32)
	if err != nil {
		t.Fatalf("reserveDecoded: %v", err)
	}
	if cached, err := cache.put(
		textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1},
		textV2RewriteDecodedBlock{entries: make([]textV2RewriteValidityEntry, 32), cowBytes: cowBytes},
	); err != nil || !cached {
		t.Fatalf("put cached=%v err=%v", cached, err)
	}

	// Single-rounded charge for a 600-byte record is 1,024 B (double-rounding
	// would demand 2,048 B). Pin free headroom to exactly singleCharge.
	singleCharge := memtable.COWAllocationCharge(600)
	doubleCharge := memtable.COWAllocationCharge(singleCharge)
	if doubleCharge <= singleCharge {
		// On architectures where COWAllocationCharge is idempotent, still verify exact charge.
		doubleCharge = singleCharge + 512
	}

	blocker, err := budget.AdmitNativeBytes(0)
	if err != nil {
		t.Fatalf("AdmitNativeBytes(blocker): %v", err)
	}
	defer blocker.Close()
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	if avail <= singleCharge {
		t.Fatalf("insufficient fixture headroom=%d for singleCharge=%d", avail, singleCharge)
	}
	if err := blocker.Resize(avail - singleCharge); err != nil {
		t.Fatalf("blocker.Resize: %v", err)
	}

	reservedBefore := budget.Stats().ReservedBytes
	if err := cache.reserveSource(singleCharge); err != nil {
		t.Fatalf("reserveSource(%d) failed under exact single-rounded headroom: %v", singleCharge, err)
	}
	if cache.evictions != 0 {
		t.Fatalf("reserveSource(%d) triggered %d evictions (charge was double-rounded)", singleCharge, cache.evictions)
	}
	if cache.srcCharge != singleCharge {
		t.Fatalf("srcCharge=%d want %d", cache.srcCharge, singleCharge)
	}
	if delta := budget.Stats().ReservedBytes - reservedBefore; delta != singleCharge {
		t.Fatalf("ReservedBytes delta=%d want %d (single rounding)", delta, singleCharge)
	}
	cache.releaseSource()
	if cache.srcCharge != 0 || budget.Stats().ReservedBytes != reservedBefore {
		t.Fatalf("releaseSource did not restore budget: srcCharge=%d reserved=%d want %d", cache.srcCharge, budget.Stats().ReservedBytes, reservedBefore)
	}
}

func TestTextV2RewriteBlockCacheLegacyScratchAndIndexWithinMaxBytes(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Insert 64 docs with long document IDs so the docMap raw block is > 4 KiB.
	const docsN = 64
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("%s-%04d", strings.Repeat("longdocid/", 12), i))
		docs[i] = []byte(`{"body":"scratchbound"}`)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	const tightCap = 4096
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
		if !ok {
			t.Fatal("missing lexical index")
		}
		searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
		if err != nil {
			t.Fatalf("newTextV2SearchContext: %v", err)
		}
		cache := &textV2RewriteBlockCache{maxBytes: tightCap}
		defer cache.close()

		if _, _, err := cache.normEntry(snap, catalog, searchCtx, 1); err != nil {
			t.Fatalf("normEntry: %v", err)
		}
		if _, _, err := cache.docMapEntry(snap, catalog, searchCtx, 1); err != nil {
			t.Fatalf("docMapEntry: %v", err)
		}
		// Total retained storage (decoded entries + index slices + rawScratch)
		// must strictly obey tightCap, and oversized docMap scratch (> tightCap/4)
		// must NOT be retained.
		if cache.scratchBytes() > tightCap/4 {
			t.Fatalf("oversized rawScratch retained: cap=%d want <= %d", cache.scratchBytes(), tightCap/4)
		}
		if cache.retainedBytes > tightCap || cache.peakBytes > tightCap {
			t.Fatalf("retained=%d peak=%d exceeded tightCap=%d (entries=%d index=%d scratch=%d)", cache.retainedBytes, cache.peakBytes, tightCap, cache.entryRetainedBytes, cache.indexBytes(), cache.scratchBytes())
		}
	})
}

func TestTextV2RewriteBlockCacheRawScratchMultiEvictionPeakStaysWithinMaxBytes(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Create a docMap block ~2 KiB raw so cap(raw) <= maxBytes/4 (maxBytes = 10 KiB)
	// while requiring >= 2 LRU evictions of 512 B blocks to fit.
	const docsN = 32
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("%s-%04d", strings.Repeat("p/", 26), i))
		docs[i] = []byte(`{"body":"multievict"}`)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	const maxBytes = 10 << 10 // maxBytes/4 = 2560 B
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
		if !ok {
			t.Fatal("missing lexical index")
		}
		searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
		if err != nil {
			t.Fatalf("newTextV2SearchContext: %v", err)
		}
		cache := &textV2RewriteBlockCache{maxBytes: maxBytes}
		defer cache.close()

		// Fill cache near maxBytes with small cached norm blocks (20 entries = 480 B each).
		const smallEntries = 20
		for i := 0; i < 16; i++ {
			key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*128 + 1)}
			cached, err := cache.put(key, textV2RewriteDecodedBlock{
				entries: make([]textV2RewriteValidityEntry, smallEntries),
			})
			if err != nil || !cached {
				t.Fatalf("seed put(%d) cached=%v err=%v", i, cached, err)
			}
		}
		if cache.retainedBytes > maxBytes || cache.peakBytes > maxBytes {
			t.Fatalf("seed exceeded maxBytes: retained=%d peak=%d max=%d", cache.retainedBytes, cache.peakBytes, maxBytes)
		}
		if cache.retainedBytes < maxBytes-1536 {
			t.Fatalf("expected seeded cache near maxBytes=%d, got retained=%d", maxBytes, cache.retainedBytes)
		}
		evictionsBefore := cache.evictions

		var keyBuf [10]byte
		keyBuf[0] = textV2KeyVersion
		keyBuf[1] = textV2KeyKindBlock
		binary.BigEndian.PutUint64(keyBuf[2:], 1)
		raw, found, err := cache.getLegacyBlockRaw(snap, catalog, textV2RewriteBlockKindDocMap, searchCtx.docMapRootName, keyBuf[:])
		if err != nil || !found {
			t.Fatalf("getLegacyBlockRaw found=%v err=%v", found, err)
		}
		if cap(raw) > maxBytes/4 {
			t.Fatalf("fixture raw cap=%d exceeded maxBytes/4=%d", cap(raw), maxBytes/4)
		}
		evictionsDelta := cache.evictions - evictionsBefore
		if evictionsDelta < 2 {
			t.Fatalf("expected >= 2 LRU evictions to retain rawScratch (cap=%d), got %d", cap(raw), evictionsDelta)
		}
		if cache.scratchBytes() != cap(raw) {
			t.Fatalf("expected rawScratch retained with cap=%d, got %d", cap(raw), cache.scratchBytes())
		}
		if cache.retainedBytes > maxBytes || cache.peakBytes > maxBytes {
			t.Fatalf("rawScratch multi-eviction inflated peakBytes past cap: retained=%d peak=%d max=%d", cache.retainedBytes, cache.peakBytes, maxBytes)
		}
	})
}

func TestTextV2RewriteTermSlabBindingAndResetClearNoPinning(t *testing.T) {
	textV2PostingRewriteTermPool.drain()
	defer textV2PostingRewriteTermPool.drain()

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Create 300 docs with 4 fields sharing "aaa_multiblock" across >= 3 sealed
	// blocks plus multiple micro blocks (via updates) so scanTextV2PostingRewriteTerms
	// grows both keySlab and freqSlab multiple times mid-term, followed by a
	// smaller single-block term "zzz_small".
	const docsN = 300
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(`{"f0":"aaa_multiblock","f1":"aaa_multiblock","f2":"aaa_multiblock","f3":"aaa_multiblock"}`)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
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
		t.Fatalf("CreateTextIndex: %v", err)
	}
	// Add 12 individual inserts so "aaa_multiblock" emits 12 distinct micro
	// posting blocks (15 total blocks, forcing multiple keySlab reallocations)
	// and "zzz_small" has 1 small block.
	for i := 0; i < 12; i++ {
		if _, err := col.Insert(
			[]byte(fmt.Sprintf("doc-extra-%02d", i)),
			[]byte(`{"f0":"aaa_multiblock","f1":"aaa_multiblock","f2":"aaa_multiblock","f3":"aaa_multiblock"}`),
		); err != nil {
			t.Fatalf("Insert extra(%d): %v", i, err)
		}
	}
	if _, err := col.Insert([]byte("doc-small"), []byte(`{"f0":"zzz_small"}`)); err != nil {
		t.Fatalf("Insert small: %v", err)
	}

	ptrInByteSlab := func(slice, slab []byte) bool {
		if len(slice) == 0 || len(slab) == 0 {
			return false
		}
		base := uintptr(unsafe.Pointer(&slab[0]))
		end := base + uintptr(cap(slab))
		p := uintptr(unsafe.Pointer(&slice[0]))
		return p >= base && p < end
	}
	ptrInUint32Slab := func(slice, slab []uint32) bool {
		if len(slice) == 0 || len(slab) == 0 {
			return false
		}
		base := uintptr(unsafe.Pointer(&slab[0]))
		end := base + uintptr(cap(slab))*unsafe.Sizeof(uint32(0))
		p := uintptr(unsafe.Pointer(&slice[0]))
		return p >= base && p < end
	}

	pbRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")
	var sawMulti, sawSmall bool
	var capturedReusable *textV2PostingRewriteTerm
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		err := scanTextV2PostingRewriteTerms(snap, catalog, pbRoot, nil, func(term *textV2PostingRewriteTerm) error {
			capturedReusable = term
			switch term.term {
			case "aaa_multiblock":
				sawMulti = true
				if len(term.oldKeys) < 10 || len(term.entries) < 300 {
					t.Fatalf("unexpected multi-block term shape: keys=%d entries=%d", len(term.oldKeys), len(term.entries))
				}
				for i, k := range term.oldKeys {
					if !ptrInByteSlab(k, term.keySlab) {
						t.Fatalf("oldKeys[%d] points outside final keySlab (pins superseded slab)", i)
					}
				}
				for i, e := range term.entries {
					if !ptrInUint32Slab(e.FieldFrequencies, term.freqSlab) {
						t.Fatalf("entries[%d].FieldFrequencies points outside final freqSlab (pins superseded slab)", i)
					}
				}
				// Populate term.live as processRewriteTerm would so we verify reset clears it too.
				term.live = append(term.live[:0], term.entries...)
			case "zzz_small":
				sawSmall = true
				if len(term.oldKeys) != 1 || len(term.entries) != 1 {
					t.Fatalf("unexpected small term shape: keys=%d entries=%d", len(term.oldKeys), len(term.entries))
				}
				if !ptrInByteSlab(term.oldKeys[0], term.keySlab) {
					t.Fatal("small term oldKeys[0] points outside final keySlab")
				}
				if !ptrInUint32Slab(term.entries[0].FieldFrequencies, term.freqSlab) {
					t.Fatal("small term entries[0].FieldFrequencies points outside final freqSlab")
				}
				// Verify tail slots past len were cleared by reset() after the large term.
				fullKeys := term.oldKeys[:cap(term.oldKeys)]
				for i := len(term.oldKeys); i < len(fullKeys); i++ {
					if fullKeys[i] != nil {
						t.Fatalf("oldKeys tail slot[%d] not cleared after reset", i)
					}
				}
				fullEntries := term.entries[:cap(term.entries)]
				for i := len(term.entries); i < len(fullEntries); i++ {
					if fullEntries[i].FieldFrequencies != nil {
						t.Fatalf("entries tail slot[%d].FieldFrequencies not cleared after reset", i)
					}
				}
				fullLive := term.live[:cap(term.live)]
				for i := len(term.live); i < len(fullLive); i++ {
					if fullLive[i].FieldFrequencies != nil {
						t.Fatalf("live tail slot[%d].FieldFrequencies not cleared after reset", i)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scanTextV2PostingRewriteTerms: %v", err)
		}
	})
	if !sawMulti || !sawSmall {
		t.Fatalf("missing expected terms: sawMulti=%v sawSmall=%v", sawMulti, sawSmall)
	}
	// After scanTextV2PostingRewriteTerms returns, re-acquire from the pool to
	// safely verify the pooled term was reset and all pointer-bearing slots were cleared.
	if capturedReusable != nil {
		got := textV2PostingRewriteTermPool.get()
		defer textV2PostingRewriteTermPool.put(got)
		if got != capturedReusable {
			t.Fatalf("expected pooled term reuse, got=%p want=%p", got, capturedReusable)
		}
		if got.term != "" || got.rawTermPrefix != nil || len(got.liveByOrd) != 0 {
			t.Fatalf("post-scan pooled term not reset: term=%q prefix=%v liveByOrd=%d", got.term, got.rawTermPrefix, len(got.liveByOrd))
		}
		for i, k := range got.oldKeys[:cap(got.oldKeys)] {
			if k != nil {
				t.Fatalf("post-scan oldKeys[%d] not cleared", i)
			}
		}
		for i, e := range got.entries[:cap(got.entries)] {
			if e.FieldFrequencies != nil {
				t.Fatalf("post-scan entries[%d].FieldFrequencies not cleared", i)
			}
		}
		for i, e := range got.live[:cap(got.live)] {
			if e.FieldFrequencies != nil {
				t.Fatalf("post-scan live[%d].FieldFrequencies not cleared", i)
			}
		}
	}
}

func TestTextV2RewriteScanReclaimsCacheOnReadSideCOWPressure(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 128 << 20
	limits.MaxRetiredBytes = 128 << 20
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
	const docsN = 4
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		docs[i] = []byte(fmt.Sprintf(`{"body":"term%03d shared"}`, i))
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
	catalog.nativeText.admitKey = func(n uint64) error {
		return admit(memtable.COWAllocationCharge(n*8 + 1024))
	}
	cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
	if err != nil {
		t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
	}
	defer cache.close()

	// Populate ~2 MiB of reclaimable validity blocks in cache.
	for i := 1; i <= 512; i++ {
		cowBytes, err := cache.reserveDecoded(128)
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", i, err)
		}
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*128 + 1)}
		if cached, err := cache.put(key, textV2RewriteDecodedBlock{
			entries:  make([]textV2RewriteValidityEntry, 128),
			cowBytes: cowBytes,
		}); err != nil || !cached {
			t.Fatalf("put(%d) cached=%v err=%v", i, cached, err)
		}
	}
	if cache.liveCharge < 1<<20 {
		t.Fatalf("expected >= 1 MiB reclaimable liveCharge, got %d", cache.liveCharge)
	}

	// Pin remaining headroom to 512 B so the native posting-block iterator's
	// read-side admissions CANNOT succeed without reclaiming cached blocks!
	if err := b.JoinNativeSemanticCleanup(); err != nil {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	blocker, err := read.engine.allocator.AdmitNativeBytes(0)
	if err != nil {
		t.Fatalf("AdmitNativeBytes(blocker): %v", err)
	}
	defer blocker.Close()
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	if avail > 512 {
		if err := blocker.Resize(avail - 512); err != nil {
			t.Fatalf("blocker.Resize: %v", err)
		}
	}

	restoreReclaim := catalog.nativeText.withCapacityReclaim(cache.reclaimOne)
	defer restoreReclaim()

	postingRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")
	scannedTerms := 0
	if err := scanTextV2PostingRewriteTerms(read.capture.Snapshot(), catalog, postingRoot, nil, func(*textV2PostingRewriteTerm) error {
		scannedTerms++
		return nil
	}); err != nil {
		t.Fatalf("scanTextV2PostingRewriteTerms should succeed by reclaiming cached blocks: %v", err)
	}
	if scannedTerms != docsN+1 {
		t.Fatalf("scannedTerms=%d want %d", scannedTerms, docsN+1)
	}
	if cache.evictions == 0 {
		t.Fatal("expected read-side COW pressure during posting scan to evict cached validity blocks")
	}
	restoreReclaim()
	cache.close()
}

func TestTextV2RewriteProcessTermReclaimsCacheBeforeRefusingCodecAndMutationAdmission(t *testing.T) {
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 128 << 20
	limits.MaxRetiredBytes = 128 << 20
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
	if _, err := col.Insert([]byte("d1"), []byte(`{"body":"reclaimable"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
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
	workspace, err := newNativeTextRewriteWorkspace(admit)
	if err != nil {
		t.Fatalf("newNativeTextRewriteWorkspace: %v", err)
	}
	idxDef, ok := findTextIndex(read.meta.TextIndexes, "lexical")
	if !ok {
		t.Fatal("missing lexical index")
	}
	snap := read.capture.Snapshot()
	searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
	if err != nil {
		t.Fatalf("newTextV2SearchContext: %v", err)
	}
	cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
	if err != nil {
		t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
	}
	defer cache.close()

	// Warm the real norm & docMap block for ordinal 1, then populate 32 additional
	// reclaimable validity blocks (~100 KiB of COW-charged cache storage).
	if _, _, err := cache.normEntry(snap, catalog, searchCtx, 1); err != nil {
		t.Fatalf("warm normEntry: %v", err)
	}
	if _, _, err := cache.docMapEntry(snap, catalog, searchCtx, 1); err != nil {
		t.Fatalf("warm docMapEntry: %v", err)
	}
	for i := 1; i <= 32; i++ {
		cowBytes, err := cache.reserveDecoded(128)
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", i, err)
		}
		entries := make([]textV2RewriteValidityEntry, 128)
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*128 + 1)}
		decoded := textV2RewriteDecodedBlock{
			blockStart: uint64(i*128 + 1),
			blockSize:  textV2DefaultNormBlockSize,
			fieldCount: 1,
			entries:    entries,
			cowBytes:   cowBytes,
		}
		if cached, err := cache.put(key, decoded); err != nil || !cached {
			t.Fatalf("put(%d) cached=%v err=%v", i, cached, err)
		}
	}
	if cache.liveCharge < 64<<10 {
		t.Fatalf("expected >= 64 KiB reclaimable cache liveCharge, got %d", cache.liveCharge)
	}

	// Pin remaining free headroom down to 512 bytes: strictly too small for
	// posting codec + mutation admission UNLESS processRewriteTerm reclaims cached
	// validity blocks first!
	if err := b.JoinNativeSemanticCleanup(); err != nil {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	blocker, err := read.engine.allocator.AdmitNativeBytes(0)
	if err != nil {
		t.Fatalf("AdmitNativeBytes(blocker): %v", err)
	}
	defer blocker.Close()
	avail := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	const tinyHeadroom = uint64(512)
	var blockerBytes uint64
	if avail > tinyHeadroom {
		blockerBytes = avail - tinyHeadroom
		if err := blocker.Resize(blockerBytes); err != nil {
			t.Fatalf("blocker.Resize: %v", err)
		}
	}
	// Confirm headroom alone cannot satisfy codec/mutation admission without reclaim.
	if probe, probeErr := read.engine.allocator.AdmitNativeBytes(4 << 10); probeErr == nil {
		probe.Close()
		t.Fatal("expected 4 KiB probe to fail with ErrCOWCapacity before cache reclaim")
	} else if !errors.Is(probeErr, memtable.ErrCOWCapacity) {
		t.Fatalf("probe err=%v want ErrCOWCapacity", probeErr)
	}

	plan := &textV2RewritePlan{
		workspace:          workspace,
		postingBlocksTable: nativeTextTable(0),
		termsTable:         nativeTextTable(0),
		docIDTable:         nativeTextTable(0),
		docMapTable:        nativeTextTable(0),
		normTable:          nativeTextTable(0),
		generationsTable:   nativeTextTable(1),
		nextStatus:         searchCtx.status,
	}
	defer resetTextV2RewritePlanTables(plan)

	term := &textV2PostingRewriteTerm{
		term:            "reclaimable",
		oldKeys:         [][]byte{encodeTextV2PostingBlockKey("reclaimable", 1, 1)},
		entries:         []textV2PostingBlockEntry{{Ordinal: 1, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}}},
		postings:        1,
		oldBlocks:       1,
		oldSealedBlocks: 1,
	}
	tStats := textV2TermStatsValue{StatsGeneration: 1, DocumentFrequency: 1, TotalTermFrequency: 1, PostingBlockCount: 1}

	if err := plan.processRewriteTerm(snap, catalog, idxDef, searchCtx, searchCtx.status, cache, term, tStats, textV2PostingBlockTargetPostings, true, nil); err != nil {
		t.Fatalf("processRewriteTerm should reclaim cached blocks instead of failing: %v", err)
	}
	if cache.evictions == 0 {
		t.Fatal("expected processRewriteTerm to reclaim cached validity blocks under tight COW headroom")
	}
	if plan.stats.TermsRewritten != 1 || plan.stats.PostingBlocksWritten != 1 {
		t.Fatalf("unexpected plan stats after reclaim: %+v", plan.stats)
	}

	// Verify fail-closed when the cache has no reclaimable storage left.
	cache.reclaimAll()
	availAfter := budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes
	if availAfter > 64 {
		blockerBytes += availAfter - 64
		if err := blocker.Resize(blockerBytes); err != nil {
			t.Fatalf("blocker.Resize(exhaust): %v", err)
		}
	}
	oldKeys := make([][]byte, 64)
	for i := range oldKeys {
		oldKeys[i] = encodeTextV2PostingBlockKey("emptyterm", uint64(i+1), uint64(i+1))
	}
	purgeTerm := &textV2PostingRewriteTerm{
		term:      "emptyterm",
		oldKeys:   oldKeys,
		oldBlocks: uint64(len(oldKeys)),
	}
	purgeStats := textV2TermStatsValue{StatsGeneration: 1, PostingBlockCount: uint64(len(oldKeys))}
	if err := plan.processRewriteTerm(snap, catalog, idxDef, searchCtx, searchCtx.status, cache, purgeTerm, purgeStats, textV2PostingBlockTargetPostings, true, nil); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("exhausted processRewriteTerm err=%v want ErrCOWCapacity", err)
	}
}

func TestTextV2RewriteBlockCacheMalformedValidationParity(t *testing.T) {
	t.Run("norm_decode_parity", func(t *testing.T) {
		validNorm := encodeTextV2NormBlockValue(textV2NormBlockValue{
			BlockStart: 1,
			BlockSize:  textV2DefaultNormBlockSize,
			FieldCount: 2,
			Entries: []textV2NormBlockEntry{
				{Ordinal: 1, Generation: 1, FieldLengths: []uint32{3, 5}},
				{Ordinal: 2, Generation: 2, Flags: textV2DocFlagTombstone, FieldLengths: []uint32{1, 0}},
			},
		})
		if _, err := decodeTextV2RewriteNormBlock(validNorm); err != nil {
			t.Fatalf("valid norm failed: %v", err)
		}
		if bs, bsz, fc, e, found, err := scanTextV2RewriteNormEntryUnadmitted(validNorm, 1); err != nil || !found ||
			bs != 1 || bsz != textV2DefaultNormBlockSize || fc != 2 || e != (textV2RewriteValidityEntry{Ordinal: 1, Generation: 1}) {
			t.Fatalf("valid norm scan(1): bs=%d bsz=%d fc=%d e=%+v found=%v err=%v", bs, bsz, fc, e, found, err)
		}
		if _, _, _, e, found, err := scanTextV2RewriteNormEntryUnadmitted(validNorm, 2); err != nil || !found ||
			e != (textV2RewriteValidityEntry{Ordinal: 2, Generation: 2, Flags: textV2DocFlagTombstone}) {
			t.Fatalf("valid norm scan(2): e=%+v found=%v err=%v", e, found, err)
		}
		if _, _, _, _, found, err := scanTextV2RewriteNormEntryUnadmitted(validNorm, 3); err != nil || found {
			t.Fatalf("valid norm scan(3): found=%v err=%v want false/nil", found, err)
		}

		buildNormHeader := func(version byte, blockStart, blockSize, fieldCount, entryCount uint64) []byte {
			b := []byte{version}
			b = appendTextUvarint(b, blockStart)
			b = appendTextUvarint(b, blockSize)
			b = appendTextUvarint(b, fieldCount)
			b = appendTextUvarint(b, entryCount)
			return b
		}

		// Build a norm block with field length overflowing uint32 (MaxUint32+1).
		overflowField := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 1, 1)
		overflowField = appendTextUvarint(overflowField, 1) // ordinal
		overflowField = appendTextUvarint(overflowField, 1) // generation
		overflowField = append(overflowField, 0)            // flags
		overflowField = appendTextUvarint(overflowField, uint64(math.MaxUint32)+1)

		// Zero fieldCount.
		zeroFields := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 0, 0)
		// Zero blockStart.
		zeroStart := buildNormHeader(textV2NormBlockValueVersion, 0, uint64(textV2DefaultNormBlockSize), 1, 0)
		// Unsupported flags.
		badFlags := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 1, 1)
		badFlags = appendTextUvarint(badFlags, 1) // ordinal
		badFlags = appendTextUvarint(badFlags, 1) // generation
		badFlags = append(badFlags, 0x80)         // unsupported flags
		badFlags = appendTextUvarint(badFlags, 1) // field length
		// Non-increasing ordinals.
		nonIncreasing := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 1, 2)
		nonIncreasing = appendTextUvarint(nonIncreasing, 2)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = append(nonIncreasing, 0)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = appendTextUvarint(nonIncreasing, 2)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = append(nonIncreasing, 0)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		// Entry count too large for remaining payload.
		hugeCount := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 2, 10)
		hugeCount = append(hugeCount, 1, 1, 0, 1)
		// Field count * entry count exceeds remaining payload.
		fieldExceedsPayload := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 4, 2)
		fieldExceedsPayload = append(fieldExceedsPayload, 1, 1, 0, 1, 1)

		// Corruption in entry[1] AFTER targetOrdinal=1 matched valid entry[0]:
		corruptFlagsAfterMatch := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 2, 2)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = append(corruptFlagsAfterMatch, 0)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 3)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 5)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 2)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = append(corruptFlagsAfterMatch, 0x80) // unsupported flags in entry[1]
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)

		overflowFieldAfterMatch := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 2, 2)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 1)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 1)
		overflowFieldAfterMatch = append(overflowFieldAfterMatch, 0)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 3)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 5)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 2)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 1)
		overflowFieldAfterMatch = append(overflowFieldAfterMatch, 0)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, 1)
		overflowFieldAfterMatch = appendTextUvarint(overflowFieldAfterMatch, uint64(math.MaxUint32)+1)

		outOfRangeAfterMatch := buildNormHeader(textV2NormBlockValueVersion, 1, uint64(textV2DefaultNormBlockSize), 2, 2)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = append(outOfRangeAfterMatch, 0)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 3)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 5)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, uint64(textV2DefaultNormBlockSize)+1) // outside [1, 129)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = append(outOfRangeAfterMatch, 0)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)

		// Set up a live DB fixture (2 indexed fields) to exercise unadmitted normEntry
		// both via oversized empty cache and via TinyLFU rejection.
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{
			[]byte(`{"title":"a","body":"b"}`),
			[]byte(`{"title":"c","body":"d"}`),
		}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		normRoot := collectionTextV2NormBlocksRootName("docs", "lexical")

		newTinyLFUFullCache := func(t *testing.T) *textV2RewriteBlockCache {
			t.Helper()
			// Seed 6 hot blocks (exact 75% load of the 8-slot minIndex tier) plus a
			// 256 B rawScratch buffer. Any 7th block requires doubling slots (8 -> 16),
			// pushing prospective retention over maxBytes even for entryCount == 0 and
			// forcing TinyLFU rejection against the freq=4 resident blocks.
			const hotEntries = 64
			const scratchCap = 256
			hotBlockBytes := hotEntries * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
			exactCap := textV2RewriteBlockCacheMinIndexBytes() + 6*hotBlockBytes + scratchCap
			c := &textV2RewriteBlockCache{
				maxBytes:   exactCap,
				rawScratch: make([]byte, 0, scratchCap),
			}
			c.syncRetainedBytes()
			for i := 0; i < 6; i++ {
				bs := uint64((100+i)*128 + 1)
				k := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: bs}
				var freq uint8
				for n := 0; n < 4; n++ {
					freq = c.noteAccess(k)
				}
				cached, putErr := c.putWithFreq(k, textV2RewriteDecodedBlock{
					blockStart: bs,
					blockSize:  textV2DefaultNormBlockSize,
					fieldCount: 2,
					entries:    make([]textV2RewriteValidityEntry, hotEntries),
				}, freq)
				if putErr != nil || !cached {
					t.Fatalf("seed hot block %d cached=%v err=%v", bs, cached, putErr)
				}
			}
			return c
		}

		cases := []struct {
			name       string
			raw        []byte
			wantSubstr string
		}{
			{name: "empty", raw: nil, wantSubstr: "empty text-v2 norm block value"},
			{name: "bad_version", raw: buildNormHeader(99, 1, uint64(textV2DefaultNormBlockSize), 1, 0), wantSubstr: "unsupported"},
			{name: "truncated", raw: validNorm[:len(validNorm)-2], wantSubstr: "length"},
			{name: "trailing_bytes", raw: append(bytes.Clone(validNorm), 0x00), wantSubstr: "trailing bytes"},
			{name: "field_length_overflow_uint32", raw: overflowField, wantSubstr: "overflows uint32"},
			{name: "zero_field_count", raw: zeroFields, wantSubstr: "field count invalid"},
			{name: "zero_block_start", raw: zeroStart, wantSubstr: "block start cannot be zero"},
			{name: "unsupported_flags", raw: badFlags, wantSubstr: "unsupported flags"},
			{name: "non_increasing_ordinal", raw: nonIncreasing, wantSubstr: "not strictly increasing"},
			{name: "entry_count_exceeds_payload", raw: hugeCount, wantSubstr: "entry count too large"},
			{name: "field_count_exceeds_payload", raw: fieldExceedsPayload, wantSubstr: "field count exceeds remaining payload"},
			{name: "corrupt_flags_after_target_ordinal", raw: corruptFlagsAfterMatch, wantSubstr: "unsupported flags"},
			{name: "field_length_overflow_after_target_ordinal", raw: overflowFieldAfterMatch, wantSubstr: "overflows uint32"},
			{name: "ordinal_out_of_range_after_target_ordinal", raw: outOfRangeAfterMatch, wantSubstr: "outside block"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, searchErr := decodeTextV2SearchNormBlock(tc.raw)
				_, rewriteErr := decodeTextV2RewriteNormBlock(tc.raw)
				if searchErr == nil {
					t.Fatalf("expected search norm decoder error for %s", tc.name)
				}
				if rewriteErr == nil {
					t.Fatalf("expected rewrite norm decoder error for %s (searchErr=%v)", tc.name, searchErr)
				}
				if rewriteErr.Error() != searchErr.Error() {
					t.Fatalf("error mismatch for %s:\n rewrite=%q\n  search=%q", tc.name, rewriteErr.Error(), searchErr.Error())
				}
				if !strings.Contains(rewriteErr.Error(), tc.wantSubstr) {
					t.Fatalf("norm error for %s = %q, want substring %q", tc.name, rewriteErr.Error(), tc.wantSubstr)
				}
				for _, targetOrd := range []uint64{1, 2} {
					_, _, _, _, _, scanErr := scanTextV2RewriteNormEntryUnadmitted(tc.raw, targetOrd)
					if scanErr == nil {
						t.Fatalf("expected scanTextV2RewriteNormEntryUnadmitted(ord=%d) error for %s", targetOrd, tc.name)
					}
					if scanErr.Error() != rewriteErr.Error() {
						t.Fatalf("unadmitted norm scan(ord=%d) error mismatch for %s:\n   scan=%q\nrewrite=%q",
							targetOrd, tc.name, scanErr.Error(), rewriteErr.Error())
					}
				}

				storedRaw := tc.raw
				if storedRaw == nil {
					storedRaw = []byte{}
				}
				corruptTextRootValue(t, d, "docs", normRoot, encodeTextV2BlockKey(1), storedRaw)
				withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
					idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
					searchCtx, ctxErr := newTextV2SearchContext(snap, catalog, idxDef, nil)
					if ctxErr != nil {
						t.Fatalf("newTextV2SearchContext: %v", ctxErr)
					}

					// Unadmitted via oversized empty cache.
					oversizedCache := &textV2RewriteBlockCache{maxBytes: 64}
					defer oversizedCache.close()
					if _, _, entryErr := oversizedCache.normEntry(snap, catalog, searchCtx, 1); entryErr == nil || entryErr.Error() != rewriteErr.Error() {
						t.Fatalf("oversized normEntry error for %s = %v, want %q", tc.name, entryErr, rewriteErr.Error())
					}
					if oversizedCache.bypasses != 0 {
						t.Fatalf("oversized malformed normEntry incremented bypasses=%d", oversizedCache.bypasses)
					}

					// Unadmitted via TinyLFU rejection.
					lfuCache := newTinyLFUFullCache(t)
					defer lfuCache.close()
					if _, _, entryErr := lfuCache.normEntry(snap, catalog, searchCtx, 1); entryErr == nil || entryErr.Error() != rewriteErr.Error() {
						t.Fatalf("TinyLFU-rejected normEntry error for %s = %v, want %q", tc.name, entryErr, rewriteErr.Error())
					}
					if lfuCache.bypasses != 0 || lfuCache.evictions != 0 {
						t.Fatalf("TinyLFU-rejected malformed normEntry mutated cache: bypasses=%d evictions=%d", lfuCache.bypasses, lfuCache.evictions)
					}
				})
			})
		}

		// Also verify key/header mismatch (valid 1-field norm block in a 2-field index)
		// fails closed identically when unadmitted without incrementing bypasses.
		wrongFieldCountNorm := encodeTextV2NormBlockValue(textV2NormBlockValue{
			BlockStart: 1,
			BlockSize:  textV2DefaultNormBlockSize,
			FieldCount: 1,
			Entries:    []textV2NormBlockEntry{{Ordinal: 1, Generation: 1, FieldLengths: []uint32{3}}},
		})
		corruptTextRootValue(t, d, "docs", normRoot, encodeTextV2BlockKey(1), wrongFieldCountNorm)
		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
			searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
			if err != nil {
				t.Fatalf("newTextV2SearchContext: %v", err)
			}
			admittedCache := newTextV2RewriteBlockCache()
			_, _, wantErr := admittedCache.normEntry(snap, catalog, searchCtx, 1)
			if wantErr == nil || !strings.Contains(wantErr.Error(), "key/value mismatch") {
				t.Fatalf("admitted normEntry mismatch err=%v", wantErr)
			}
			lfuCache := newTinyLFUFullCache(t)
			defer lfuCache.close()
			_, _, gotErr := lfuCache.normEntry(snap, catalog, searchCtx, 1)
			if gotErr == nil || gotErr.Error() != wantErr.Error() {
				t.Fatalf("TinyLFU-rejected normEntry mismatch err=%v want %q", gotErr, wantErr.Error())
			}
			if lfuCache.bypasses != 0 || lfuCache.evictions != 0 {
				t.Fatalf("mismatch mutated cache: bypasses=%d evictions=%d", lfuCache.bypasses, lfuCache.evictions)
			}
		})
	})

	t.Run("docmap_decode_parity", func(t *testing.T) {
		validDocMap := encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
			BlockStart: 1,
			BlockSize:  textV2DefaultDocMapBlockSize,
			Entries: []textV2DocMapEntry{
				{Ordinal: 1, Generation: 1, DocumentID: []byte("d1")},
				{Ordinal: 2, Generation: 2, Flags: textV2DocFlagTombstone, DocumentID: []byte("d2")},
			},
		})
		if _, err := decodeTextV2RewriteDocMapBlock(validDocMap); err != nil {
			t.Fatalf("valid docmap failed: %v", err)
		}
		if bs, bsz, e, found, err := scanTextV2RewriteDocMapEntryUnadmitted(validDocMap, 1); err != nil || !found ||
			bs != 1 || bsz != textV2DefaultDocMapBlockSize || e != (textV2RewriteValidityEntry{Ordinal: 1, Generation: 1}) {
			t.Fatalf("valid docmap scan(1): bs=%d bsz=%d e=%+v found=%v err=%v", bs, bsz, e, found, err)
		}
		if _, _, e, found, err := scanTextV2RewriteDocMapEntryUnadmitted(validDocMap, 2); err != nil || !found ||
			e != (textV2RewriteValidityEntry{Ordinal: 2, Generation: 2, Flags: textV2DocFlagTombstone}) {
			t.Fatalf("valid docmap scan(2): e=%+v found=%v err=%v", e, found, err)
		}
		if _, _, _, found, err := scanTextV2RewriteDocMapEntryUnadmitted(validDocMap, 3); err != nil || found {
			t.Fatalf("valid docmap scan(3): found=%v err=%v want false/nil", found, err)
		}

		buildDocMapHeader := func(version byte, blockStart, blockSize, entryCount uint64) []byte {
			b := []byte{version}
			b = appendTextUvarint(b, blockStart)
			b = appendTextUvarint(b, blockSize)
			b = appendTextUvarint(b, entryCount)
			return b
		}

		// Empty documentID (len == 0).
		emptyDocID := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 1)
		emptyDocID = appendTextUvarint(emptyDocID, 1) // ordinal
		emptyDocID = appendTextUvarint(emptyDocID, 1) // generation
		emptyDocID = append(emptyDocID, 0)            // flags
		emptyDocID = appendTextUvarint(emptyDocID, 0) // len(docID) == 0

		zeroStart := buildDocMapHeader(textV2DocMapValueVersion, 0, uint64(textV2DefaultDocMapBlockSize), 0)

		badFlags := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 1)
		badFlags = appendTextUvarint(badFlags, 1) // ordinal
		badFlags = appendTextUvarint(badFlags, 1) // generation
		badFlags = append(badFlags, 0x40)         // unsupported flags
		badFlags = appendTextBytes(badFlags, []byte("a"))

		nonIncreasing := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 2)
		nonIncreasing = appendTextUvarint(nonIncreasing, 2)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = append(nonIncreasing, 0)
		nonIncreasing = appendTextBytes(nonIncreasing, []byte("a"))
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = appendTextUvarint(nonIncreasing, 1)
		nonIncreasing = append(nonIncreasing, 0)
		nonIncreasing = appendTextBytes(nonIncreasing, []byte("b"))

		hugeCount := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 10)
		hugeCount = append(hugeCount, 1, 1)

		// Corruption in entry[1] AFTER targetOrdinal=1 matched valid entry[0]:
		corruptFlagsAfterMatch := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 2)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = append(corruptFlagsAfterMatch, 0)
		corruptFlagsAfterMatch = appendTextBytes(corruptFlagsAfterMatch, []byte("d1"))
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 2)
		corruptFlagsAfterMatch = appendTextUvarint(corruptFlagsAfterMatch, 1)
		corruptFlagsAfterMatch = append(corruptFlagsAfterMatch, 0x40) // unsupported flags in entry[1]
		corruptFlagsAfterMatch = appendTextBytes(corruptFlagsAfterMatch, []byte("d2"))

		emptyDocIDAfterMatch := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 2)
		emptyDocIDAfterMatch = appendTextUvarint(emptyDocIDAfterMatch, 1)
		emptyDocIDAfterMatch = appendTextUvarint(emptyDocIDAfterMatch, 1)
		emptyDocIDAfterMatch = append(emptyDocIDAfterMatch, 0)
		emptyDocIDAfterMatch = appendTextBytes(emptyDocIDAfterMatch, []byte("d1"))
		emptyDocIDAfterMatch = appendTextUvarint(emptyDocIDAfterMatch, 2)
		emptyDocIDAfterMatch = appendTextUvarint(emptyDocIDAfterMatch, 1)
		emptyDocIDAfterMatch = append(emptyDocIDAfterMatch, 0)
		emptyDocIDAfterMatch = appendTextUvarint(emptyDocIDAfterMatch, 0) // empty docID in entry[1]

		outOfRangeAfterMatch := buildDocMapHeader(textV2DocMapValueVersion, 1, uint64(textV2DefaultDocMapBlockSize), 2)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = append(outOfRangeAfterMatch, 0)
		outOfRangeAfterMatch = appendTextBytes(outOfRangeAfterMatch, []byte("d1"))
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, uint64(textV2DefaultDocMapBlockSize)+1)
		outOfRangeAfterMatch = appendTextUvarint(outOfRangeAfterMatch, 1)
		outOfRangeAfterMatch = append(outOfRangeAfterMatch, 0)
		outOfRangeAfterMatch = appendTextBytes(outOfRangeAfterMatch, []byte("d2"))

		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("d1"), []byte("d2")}, [][]byte{
			[]byte(`{"body":"a"}`),
			[]byte(`{"body":"b"}`),
		}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		docMapRoot := collectionTextV2DocMapRootName("docs", "lexical")

		newTinyLFUFullCache := func(t *testing.T) *textV2RewriteBlockCache {
			t.Helper()
			const hotEntries = 64
			const scratchCap = 256
			hotBlockBytes := hotEntries * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
			exactCap := textV2RewriteBlockCacheMinIndexBytes() + 6*hotBlockBytes + scratchCap
			c := &textV2RewriteBlockCache{
				maxBytes:   exactCap,
				rawScratch: make([]byte, 0, scratchCap),
			}
			c.syncRetainedBytes()
			for i := 0; i < 6; i++ {
				bs := uint64((100+i)*128 + 1)
				k := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: bs}
				var freq uint8
				for n := 0; n < 4; n++ {
					freq = c.noteAccess(k)
				}
				cached, putErr := c.putWithFreq(k, textV2RewriteDecodedBlock{
					blockStart: bs,
					blockSize:  textV2DefaultDocMapBlockSize,
					entries:    make([]textV2RewriteValidityEntry, hotEntries),
				}, freq)
				if putErr != nil || !cached {
					t.Fatalf("seed hot docmap block %d cached=%v err=%v", bs, cached, putErr)
				}
			}
			return c
		}

		cases := []struct {
			name       string
			raw        []byte
			wantSubstr string
		}{
			{name: "empty", raw: nil, wantSubstr: "empty text-v2 docmap block value"},
			{name: "bad_version", raw: buildDocMapHeader(99, 1, uint64(textV2DefaultDocMapBlockSize), 0), wantSubstr: "unsupported"},
			{name: "truncated", raw: validDocMap[:len(validDocMap)-1], wantSubstr: "document id"},
			{name: "trailing_bytes", raw: append(bytes.Clone(validDocMap), 0x01), wantSubstr: "trailing bytes"},
			{name: "empty_document_id", raw: emptyDocID, wantSubstr: "missing document id"},
			{name: "zero_block_start", raw: zeroStart, wantSubstr: "block start cannot be zero"},
			{name: "unsupported_flags", raw: badFlags, wantSubstr: "unsupported flags"},
			{name: "non_increasing_ordinal", raw: nonIncreasing, wantSubstr: "not strictly increasing"},
			{name: "entry_count_exceeds_payload", raw: hugeCount, wantSubstr: "entry count too large"},
			{name: "corrupt_flags_after_target_ordinal", raw: corruptFlagsAfterMatch, wantSubstr: "unsupported flags"},
			{name: "empty_document_id_after_target_ordinal", raw: emptyDocIDAfterMatch, wantSubstr: "missing document id"},
			{name: "ordinal_out_of_range_after_target_ordinal", raw: outOfRangeAfterMatch, wantSubstr: "outside block"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, searchErr := decodeTextV2SearchDocMapBlock(tc.raw)
				_, rewriteErr := decodeTextV2RewriteDocMapBlock(tc.raw)
				if searchErr == nil {
					t.Fatalf("expected search docmap decoder error for %s", tc.name)
				}
				if rewriteErr == nil {
					t.Fatalf("expected rewrite docmap decoder error for %s (searchErr=%v)", tc.name, searchErr)
				}
				if rewriteErr.Error() != searchErr.Error() {
					t.Fatalf("error mismatch for %s:\n rewrite=%q\n  search=%q", tc.name, rewriteErr.Error(), searchErr.Error())
				}
				if !strings.Contains(rewriteErr.Error(), tc.wantSubstr) {
					t.Fatalf("docmap error for %s = %q, want substring %q", tc.name, rewriteErr.Error(), tc.wantSubstr)
				}
				for _, targetOrd := range []uint64{1, 2} {
					_, _, _, _, scanErr := scanTextV2RewriteDocMapEntryUnadmitted(tc.raw, targetOrd)
					if scanErr == nil {
						t.Fatalf("expected scanTextV2RewriteDocMapEntryUnadmitted(ord=%d) error for %s", targetOrd, tc.name)
					}
					if scanErr.Error() != rewriteErr.Error() {
						t.Fatalf("unadmitted docmap scan(ord=%d) error mismatch for %s:\n   scan=%q\nrewrite=%q",
							targetOrd, tc.name, scanErr.Error(), rewriteErr.Error())
					}
				}

				storedRaw := tc.raw
				if storedRaw == nil {
					storedRaw = []byte{}
				}
				corruptTextRootValue(t, d, "docs", docMapRoot, encodeTextV2BlockKey(1), storedRaw)
				withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
					idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
					searchCtx, ctxErr := newTextV2SearchContext(snap, catalog, idxDef, nil)
					if ctxErr != nil {
						t.Fatalf("newTextV2SearchContext: %v", ctxErr)
					}

					oversizedCache := &textV2RewriteBlockCache{maxBytes: 64}
					defer oversizedCache.close()
					if _, _, entryErr := oversizedCache.docMapEntry(snap, catalog, searchCtx, 1); entryErr == nil || entryErr.Error() != rewriteErr.Error() {
						t.Fatalf("oversized docMapEntry error for %s = %v, want %q", tc.name, entryErr, rewriteErr.Error())
					}
					if oversizedCache.bypasses != 0 {
						t.Fatalf("oversized malformed docMapEntry incremented bypasses=%d", oversizedCache.bypasses)
					}

					lfuCache := newTinyLFUFullCache(t)
					defer lfuCache.close()
					if _, _, entryErr := lfuCache.docMapEntry(snap, catalog, searchCtx, 1); entryErr == nil || entryErr.Error() != rewriteErr.Error() {
						t.Fatalf("TinyLFU-rejected docMapEntry error for %s = %v, want %q", tc.name, entryErr, rewriteErr.Error())
					}
					if lfuCache.bypasses != 0 || lfuCache.evictions != 0 {
						t.Fatalf("TinyLFU-rejected malformed docMapEntry mutated cache: bypasses=%d evictions=%d", lfuCache.bypasses, lfuCache.evictions)
					}
				})
			})
		}

		// Also verify key/header mismatch (valid docmap block for blockStart=129 stored at key 1)
		// fails closed identically when unadmitted without incrementing bypasses.
		wrongStartDocMap := encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
			BlockStart: 129,
			BlockSize:  textV2DefaultDocMapBlockSize,
			Entries:    []textV2DocMapEntry{{Ordinal: 129, Generation: 1, DocumentID: []byte("d129")}},
		})
		corruptTextRootValue(t, d, "docs", docMapRoot, encodeTextV2BlockKey(1), wrongStartDocMap)
		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
			searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
			if err != nil {
				t.Fatalf("newTextV2SearchContext: %v", err)
			}
			admittedCache := newTextV2RewriteBlockCache()
			_, _, wantErr := admittedCache.docMapEntry(snap, catalog, searchCtx, 1)
			if wantErr == nil || !strings.Contains(wantErr.Error(), "key/value mismatch") {
				t.Fatalf("admitted docMapEntry mismatch err=%v", wantErr)
			}
			lfuCache := newTinyLFUFullCache(t)
			defer lfuCache.close()
			_, _, gotErr := lfuCache.docMapEntry(snap, catalog, searchCtx, 1)
			if gotErr == nil || gotErr.Error() != wantErr.Error() {
				t.Fatalf("TinyLFU-rejected docMapEntry mismatch err=%v want %q", gotErr, wantErr.Error())
			}
			if lfuCache.bypasses != 0 || lfuCache.evictions != 0 {
				t.Fatalf("mismatch mutated cache: bypasses=%d evictions=%d", lfuCache.bypasses, lfuCache.evictions)
			}
		})
	})

	t.Run("lazy_docmap_lookup_preserved_for_stale_entries", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"staleonly"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		if err := col.Delete([]byte("d1")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		// Corrupt the docmap block: because d1 is tombstoned in the norm block,
		// lazy docmap lookup must skip fetching docmap during filterCurrentEntries.
		docMapRoot := collectionTextV2DocMapRootName("docs", "lexical")
		corruptTextRootValue(t, d, "docs", docMapRoot, encodeTextV2BlockKey(1), []byte{0xff})

		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
			if !ok {
				t.Fatal("missing lexical index")
			}
			searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
			if err != nil {
				t.Fatalf("newTextV2SearchContext: %v", err)
			}
			cache := newTextV2RewriteBlockCache()
			term := &textV2PostingRewriteTerm{
				term:      "staleonly",
				oldBlocks: 1,
				entries: []textV2PostingBlockEntry{
					{Ordinal: 1, Generation: 1, TermFrequency: 1, FieldFrequencies: []uint32{1}},
				},
			}
			if err := term.filterCurrentEntries(snap, catalog, searchCtx, cache, nil); err != nil {
				t.Fatalf("filterCurrentEntries failed (docmap lookup was not lazy): %v", err)
			}
			if term.stale != 1 || len(term.live) != 0 {
				t.Fatalf("stale=%d live=%d want stale=1 live=0", term.stale, len(term.live))
			}
		})
	})

	t.Run("bounds_and_missing_entry_errors", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"alpha"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{Name: "lexical", Version: TextIndexVersionV2, Fields: []TextIndexField{{Field: "body"}}}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			idxDef, _ := findTextIndex(catalog.meta.TextIndexes, "lexical")
			searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
			if err != nil {
				t.Fatalf("newTextV2SearchContext: %v", err)
			}
			cache := newTextV2RewriteBlockCache()
			// Missing entry inside existing block 1.
			if _, _, err := cache.normEntry(snap, catalog, searchCtx, 2); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("missing norm entry err=%v want ErrTextIndexStorageCorrupt", err)
			}
			if _, _, err := cache.docMapEntry(snap, catalog, searchCtx, 2); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("missing docmap entry err=%v want ErrTextIndexStorageCorrupt", err)
			}
			// Missing block 129.
			if _, _, err := cache.normEntry(snap, catalog, searchCtx, 129); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("missing norm block err=%v want ErrTextIndexStorageCorrupt", err)
			}
			if _, _, err := cache.docMapEntry(snap, catalog, searchCtx, 129); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("missing docmap block err=%v want ErrTextIndexStorageCorrupt", err)
			}
			// Generation exceeding NormGeneration / DocMapGeneration.
			lowGenCtx := *searchCtx
			lowGenCtx.status.NormGeneration = 0
			if _, _, err := cache.normEntry(snap, catalog, &lowGenCtx, 1); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("norm generation overflow err=%v want ErrTextIndexStorageCorrupt", err)
			}
			lowGenCtx = *searchCtx
			lowGenCtx.status.DocMapGeneration = 0
			if _, _, err := cache.docMapEntry(snap, catalog, &lowGenCtx, 1); !errors.Is(err, ErrTextIndexStorageCorrupt) {
				t.Fatalf("docmap generation overflow err=%v want ErrTextIndexStorageCorrupt", err)
			}
		})
	})
}

func TestTextV2RewriteV1BlockNearInlineTargetDoesNotSkipRewrite(t *testing.T) {
	// Build a collection with 128 fields and 124 docs so a single sealed posting
	// block for "bigterm" has <= 128 postings and a v1 encoded size inside
	// [16381, 16384]. Re-encoding to v2 adds 4 checksum bytes, pushing it past
	// textV2PostingBlockInlineTargetBytes (16384) and forcing a 2-block split.
	const numFields = 128
	fields := make([]TextIndexField, numFields)
	for i := 0; i < numFields; i++ {
		fields[i] = TextIndexField{Field: fmt.Sprintf("f%03d", i)}
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  fields,
	}

	// Find an entry count <= 128 where a single v1 sealed block has raw length in
	// [textV2PostingBlockInlineTargetBytes-3, textV2PostingBlockInlineTargetBytes].
	var docsN int
	var extraFreq int
	for n := 118; n <= 128 && docsN == 0; n++ {
		entries := make([]textV2PostingBlockEntry, n)
		for i := 0; i < n; i++ {
			freqs := make([]uint32, numFields)
			freqs[0] = 1
			entries[i] = textV2PostingBlockEntry{
				Ordinal:          uint64(i + 1),
				Generation:       1,
				TermFrequency:    1,
				FieldFrequencies: freqs,
			}
		}
		block, err := newTextV2PostingBlockValueFromSorted(textV2PostingBlockKindSealed, entries, numFields, 1)
		if err != nil {
			t.Fatalf("newTextV2PostingBlockValueFromSorted: %v", err)
		}
		v1Len := len(encodeTextV2PostingBlockValueFromSorted(block, block.Entries)) - textV2PostingBlockChecksumBytes
		if v1Len >= textV2PostingBlockInlineTargetBytes-3 && v1Len <= textV2PostingBlockInlineTargetBytes {
			docsN = n
			break
		}
		if v1Len < textV2PostingBlockInlineTargetBytes-3 && textV2PostingBlockInlineTargetBytes-v1Len <= 140 {
			// Increasing field0 frequency on k docs from 1 (1B uvarint) to 128 (2B uvarint)
			// adds +2 bytes per doc (TermFrequency + FieldFrequencies[0]) plus +2 for summary max.
			for _, targetLen := range []int{textV2PostingBlockInlineTargetBytes, textV2PostingBlockInlineTargetBytes - 1} {
				gap := targetLen - v1Len
				if gap >= 4 && gap%2 == 0 && (gap-2)/2 <= n {
					docsN = n
					extraFreq = (gap - 2) / 2
					break
				}
			}
		}
	}
	if docsN == 0 {
		t.Fatal("failed to find entry count landing v1 block length in [16381, 16384]")
	}

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	big128 := strings.Repeat("bigterm ", 128)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%03d", i))
		if i < extraFreq {
			docs[i] = []byte(fmt.Sprintf(`{"f000":%q}`, strings.TrimSpace(big128)))
		} else {
			docs[i] = []byte(`{"f000":"bigterm"}`)
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	// Build the exact v1 sealed posting block (version=1, no 4-byte checksum)
	// directly from the live entries so its length is in [16381, 16384].
	entries := make([]textV2PostingBlockEntry, docsN)
	for i := 0; i < docsN; i++ {
		freqs := make([]uint32, numFields)
		tf := uint32(1)
		if i < extraFreq {
			tf = 128
		}
		freqs[0] = tf
		entries[i] = textV2PostingBlockEntry{
			Ordinal:          uint64(i + 1),
			Generation:       1,
			TermFrequency:    tf,
			FieldFrequencies: freqs,
		}
	}
	block, err := newTextV2PostingBlockValueFromSorted(textV2PostingBlockKindSealed, entries, numFields, 1)
	if err != nil {
		t.Fatalf("newTextV2PostingBlockValueFromSorted: %v", err)
	}
	v2Raw := encodeTextV2PostingBlockValueFromSorted(block, block.Entries)
	v1Raw := append([]byte(nil), v2Raw[:len(v2Raw)-textV2PostingBlockChecksumBytes]...)
	v1Raw[0] = textV2PostingBlockValueVersionV1
	if len(v1Raw) < textV2PostingBlockInlineTargetBytes-3 || len(v1Raw) > textV2PostingBlockInlineTargetBytes {
		t.Fatalf("v1Raw len=%d want in [%d, %d]", len(v1Raw), textV2PostingBlockInlineTargetBytes-3, textV2PostingBlockInlineTargetBytes)
	}
	if len(v2Raw) <= textV2PostingBlockInlineTargetBytes {
		t.Fatalf("v2Raw len=%d want > %d", len(v2Raw), textV2PostingBlockInlineTargetBytes)
	}

	// Replace whatever CreateTextIndex wrote for "bigterm" with the single v1
	// sealed block, and update term stats + status counters to match 1 sealed block.
	pbRoot := collectionTextV2PostingBlocksRootName("docs", "lexical")
	termsRoot := collectionTextV2TermsRootName("docs", "lexical")
	genRoot := collectionTextV2GenerationsRootName("docs", "lexical")

	var oldPBKeys [][]byte
	var totalTF uint64
	for _, e := range entries {
		totalTF += uint64(e.TermFrequency)
	}
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		it, err := collectionIteratorAtCatalogRoot(snap, catalog, pbRoot, nil, nil, false)
		if err != nil {
			t.Fatalf("iter pb: %v", err)
		}
		defer func() { _ = it.Close() }()
		for it.Valid() {
			if !it.IsDeleted() && !bytes.Equal(it.UnsafeKey(), encodeTextV2FormatKey()) {
				oldPBKeys = append(oldPBKeys, bytes.Clone(it.UnsafeKey()))
			}
			it.Next()
		}
	})
	singleKey := encodeTextV2PostingBlockKey("bigterm", 1, 1)
	var delKeys [][]byte
	for _, k := range oldPBKeys {
		if !bytes.Equal(k, singleKey) {
			delKeys = append(delKeys, k)
		}
	}
	mutateTextRootKeysForRewriteTest(t, d, "docs", pbRoot, map[string][]byte{string(singleKey): v1Raw}, delKeys)
	corruptTextRootValue(t, d, "docs", termsRoot, encodeTextV2TermStatsKey("bigterm"), encodeTextV2TermStatsValue(textV2TermStatsValue{
		StatsGeneration:    1,
		DocumentFrequency:  uint64(docsN),
		TotalTermFrequency: totalTF,
		PostingBlockCount:  1,
	}))
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		st, ok, err := readTextV2StatusAtRoot(snap, catalog, genRoot)
		if err != nil || !ok {
			t.Fatalf("read status ok=%v err=%v", ok, err)
		}
		st.SealedPostingBlocks = 1
		st.MicroPostingBlocks = 0
		st.DeltaPostingBlocks = 0
		st.StalePostings = 0
		corruptTextRootValue(t, d, "docs", genRoot, encodeTextV2StatusKey(), encodeTextV2IndexStatusValue(st))
	})

	// Run buildTextV2RewritePlan with Force=false: v1 block has !firstBlockHasChecksum,
	// so it MUST NOT take the unchanged single-block v2 fast path and MUST split into 2 v2 blocks.
	withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
		idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
		if !ok {
			t.Fatal("missing lexical index")
		}
		plan, err := buildTextV2RewritePlan(context.Background(), snap, catalog, idxDef, TextIndexRewriteOptions{Force: false}, nil)
		if err != nil {
			t.Fatalf("buildTextV2RewritePlan: %v", err)
		}
		defer resetTextV2RewritePlanTables(plan)
		if !plan.postingChanged || plan.stats.TermsRewritten != 1 || plan.stats.PostingBlocksWritten != 2 {
			t.Fatalf("v1 near-inline-target block falsely skipped rewrite: postingChanged=%v stats=%+v", plan.postingChanged, plan.stats)
		}
	})
}

func BenchmarkTextV2RewritePlan_SteadyStateSealedCorpus(b *testing.B) {
	const docsN = 3072
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, b.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for j := 0; j < docsN; j++ {
		ids[j] = []byte(fmt.Sprintf("repo/src/pkg%02d/module%03d/file_%05d.go", j%16, j%128, j))
		docs[j] = []byte(fmt.Sprintf(
			`{"title":"pkg%02d handler%04d","body":"common%02d bucket%03d symbol%04d unique%05d alpha%03d beta%03d"}`,
			j%32, j%1024, j%64, j%256, j%1536, j, j%512, (j*7)%512,
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}
	// Introduce 1 small update so AllowZeroDebtFastSkip is bypassed while >99% of
	// terms remain unchanged single-block sealed terms.
	if _, _, err := col.Update(ids[0], func([]byte) ([]byte, bool, error) {
		return []byte(`{"title":"pkg00 revised","body":"updated0001"}`), true, nil
	}); err != nil {
		b.Fatalf("Update: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil || catalog == nil {
		b.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		b.Fatal("missing lexical index")
	}

	var last TextIndexRewriteStats
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan, err := buildTextV2RewritePlan(ctx, snap, catalog, idxDef, TextIndexRewriteOptions{}, nil)
		if err != nil {
			b.Fatalf("buildTextV2RewritePlan: %v", err)
		}
		last = plan.stats
		resetTextV2RewritePlanTables(plan)
	}
	b.StopTimer()
	if last.TermsScanned < 4000 || last.TermsRewritten == 0 || last.TermsRewritten >= last.TermsScanned/10 {
		b.Fatalf("unexpected steady-state rewrite shape: scanned=%d rewritten=%d", last.TermsScanned, last.TermsRewritten)
	}
	b.ReportMetric(float64(last.TermsScanned), "terms_scanned/op")
	b.ReportMetric(float64(last.TermsRewritten), "terms_rewritten/op")
	b.ReportMetric(float64(last.PostingBlocksRead), "posting_blocks_read/op")
}

func textV2RewriteTestCacheCapForBlocks(blocks, entriesPerBlock, scratchCap int) int {
	blockBytes, ok := textV2RewriteValidityEntrySliceBytes(uint64(entriesPerBlock))
	if !ok {
		panic("entriesPerBlock overflow")
	}
	return blocks*blockBytes + textV2RewriteBlockCacheMinIndexBytes() + scratchCap + blockBytes/2
}

func TestTextV2RewriteBlockCacheUnadmittedColdScanZeroAllocAndParity(t *testing.T) {
	const (
		hotBlockGroups  = 2  // 2 norm + 2 docmap = 4 hot blocks (ordinals 1, 129)
		coldBlockGroups = 16 // 16 norm + 16 docmap = 32 cold blocks
		docsPerBlock    = 128
		docsN           = (hotBlockGroups + coldBlockGroups) * docsPerBlock
	)

	t.Run("legacy_inline_zero_alloc_and_bypass_counters", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		ids := make([][]byte, docsN)
		docs := make([][]byte, docsN)
		for i := 0; i < docsN; i++ {
			ids[i] = []byte(fmt.Sprintf("d%04d", i))
			docs[i] = []byte(`{"title":"t","body":"b"}`)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}

		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
			if !ok {
				t.Fatal("missing lexical index")
			}
			searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
			if err != nil {
				t.Fatalf("newTextV2SearchContext: %v", err)
			}

			// Derive maxBytes from target struct sizes so 4 hot blocks + minIndex +
			// rawScratch fit comfortably while a 5th block is strictly rejected on
			// both 64-bit and 32-bit (GOARCH=386) targets, and cap(rawScratch) <= maxBytes/4.
			const scratchCap = 2048
			cap4HotBlocks := textV2RewriteTestCacheCapForBlocks(4, docsPerBlock, scratchCap)
			cache := &textV2RewriteBlockCache{
				maxBytes:   cap4HotBlocks,
				rawScratch: make([]byte, 0, scratchCap),
			}
			cache.syncRetainedBytes()
			defer cache.close()

			hotOrdinals := [2]uint64{1, 129}
			for pass := 0; pass < 8; pass++ {
				for _, ord := range hotOrdinals {
					if e, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
						t.Fatalf("warm normEntry(%d) entry=%+v ok=%v err=%v", ord, e, ok, err)
					}
					if e, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
						t.Fatalf("warm docMapEntry(%d) entry=%+v ok=%v err=%v", ord, e, ok, err)
					}
				}
			}
			if cache.count != 4 || cache.bypasses != 0 || cache.evictions != 0 {
				t.Fatalf("after hot warmup: count=%d bypasses=%d evictions=%d want 4/0/0", cache.count, cache.bypasses, cache.evictions)
			}
			if cache.scratchBytes() != 2048 {
				t.Fatalf("expected pre-warmed rawScratch cap=2048 to be retained, got %d", cache.scratchBytes())
			}

			hitsBefore := cache.hits
			missesBefore := cache.misses
			var step uint64
			allocs := testing.AllocsPerRun(100, func() {
				for _, hotOrd := range hotOrdinals {
					if e, ok, err := cache.normEntry(snap, catalog, searchCtx, hotOrd); err != nil || !ok || e.Ordinal != hotOrd {
						t.Fatalf("hot normEntry(%d) ok=%v err=%v", hotOrd, ok, err)
					}
					if e, ok, err := cache.docMapEntry(snap, catalog, searchCtx, hotOrd); err != nil || !ok || e.Ordinal != hotOrd {
						t.Fatalf("hot docMapEntry(%d) ok=%v err=%v", hotOrd, ok, err)
					}
				}
				coldGroup := uint64(hotBlockGroups) + (step & uint64(coldBlockGroups-1))
				// Vary target ordinal across start/middle/end of each 128-doc block.
				coldOrd := coldGroup*docsPerBlock + 1 + ((step * 37) % docsPerBlock)
				step++
				normE, ok, err := cache.normEntry(snap, catalog, searchCtx, coldOrd)
				if err != nil || !ok || normE.Ordinal != coldOrd || normE.Generation != 1 {
					t.Fatalf("cold normEntry(%d) entry=%+v ok=%v err=%v", coldOrd, normE, ok, err)
				}
				docE, ok, err := cache.docMapEntry(snap, catalog, searchCtx, coldOrd)
				if err != nil || !ok || docE.Ordinal != coldOrd || docE.Generation != 1 {
					t.Fatalf("cold docMapEntry(%d) entry=%+v ok=%v err=%v", coldOrd, docE, ok, err)
				}
			})
			if allocs != 0 {
				t.Fatalf("TinyLFU-rejected cold normEntry+docMapEntry allocs=%v want 0", allocs)
			}
			if cache.evictions != 0 || cache.count != 4 {
				t.Fatalf("hot working set disturbed: count=%d evictions=%d want 4/0", cache.count, cache.evictions)
			}
			if gotHits := cache.hits - hitsBefore; gotHits != 4*step {
				t.Fatalf("hot hits=%d want %d", gotHits, 4*step)
			}
			if gotMisses := cache.misses - missesBefore; gotMisses != 2*step {
				t.Fatalf("cold misses=%d want %d", gotMisses, 2*step)
			}
			if cache.bypasses != 2*step {
				t.Fatalf("TinyLFU bypasses=%d want %d", cache.bypasses, 2*step)
			}
			if cache.retainedBytes > cap4HotBlocks || cache.peakBytes > cap4HotBlocks {
				t.Fatalf("cap exceeded: retained=%d peak=%d max=%d", cache.retainedBytes, cache.peakBytes, cap4HotBlocks)
			}

			// Empty cache with oversized block derived from target struct sizes:
			// 1 block + scratch + minIndex == oversizedMaxBytes + 1 (> maxBytes), while
			// oversizedScratchCap <= oversizedMaxBytes/4 on both 64-bit and GOARCH=386
			// so rawScratch is retained: 0 allocs AND bypasses == 0.
			const oversizedScratchCap = 768
			fullBlockBytes, ok := textV2RewriteValidityEntrySliceBytes(docsPerBlock)
			if !ok {
				t.Fatal("docsPerBlock byte size overflow")
			}
			oversizedMaxBytes := fullBlockBytes + textV2RewriteBlockCacheMinIndexBytes() + oversizedScratchCap - 1
			if oversizedScratchCap > oversizedMaxBytes/4 {
				t.Fatalf("oversizedScratchCap=%d exceeds oversizedMaxBytes/4=%d", oversizedScratchCap, oversizedMaxBytes/4)
			}
			oversizedCache := &textV2RewriteBlockCache{
				maxBytes:   oversizedMaxBytes,
				rawScratch: make([]byte, 0, oversizedScratchCap),
			}
			oversizedCache.syncRetainedBytes()
			defer oversizedCache.close()
			// Prime normReader once before counting steady-state oversized misses.
			if e, ok, err := oversizedCache.normEntry(snap, catalog, searchCtx, 1); err != nil || !ok || e.Ordinal != 1 {
				t.Fatalf("prime oversized normEntry: entry=%+v ok=%v err=%v", e, ok, err)
			}
			if oversizedCache.bypasses != 0 || oversizedCache.count != 0 {
				t.Fatalf("after prime oversized normEntry: count=%d bypasses=%d want 0/0", oversizedCache.count, oversizedCache.bypasses)
			}
			oversizedAllocs := testing.AllocsPerRun(100, func() {
				if e, ok, err := oversizedCache.normEntry(snap, catalog, searchCtx, 64); err != nil || !ok || e.Ordinal != 64 {
					t.Fatalf("oversized normEntry(64): entry=%+v ok=%v err=%v", e, ok, err)
				}
			})
			if oversizedAllocs != 0 {
				t.Fatalf("oversized empty-cache normEntry allocs=%v want 0", oversizedAllocs)
			}
			if oversizedCache.bypasses != 0 || oversizedCache.count != 0 || oversizedCache.evictions != 0 {
				t.Fatalf("oversized empty-cache counters: count=%d bypasses=%d evictions=%d want 0/0/0",
					oversizedCache.count, oversizedCache.bypasses, oversizedCache.evictions)
			}

			// Ultra-tiny cap smaller than minIndex (both norm and docmap oversized on empty cache): bypasses must stay 0.
			tinyMaxBytes := textV2RewriteBlockCacheMinIndexBytes() / 8
			tinyCache := &textV2RewriteBlockCache{maxBytes: tinyMaxBytes}
			defer tinyCache.close()
			for _, ord := range []uint64{1, 128, 257, 512} {
				if e, ok, err := tinyCache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
					t.Fatalf("tiny normEntry(%d) ok=%v err=%v", ord, ok, err)
				}
				if e, ok, err := tinyCache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
					t.Fatalf("tiny docMapEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
			if tinyCache.bypasses != 0 || tinyCache.count != 0 || tinyCache.retainedBytes != 0 || tinyCache.peakBytes != 0 {
				t.Fatalf("tiny 64B cache state: count=%d bypasses=%d retained=%d peak=%d want all 0",
					tinyCache.count, tinyCache.bypasses, tinyCache.retainedBytes, tinyCache.peakBytes)
			}
		})
	})

	t.Run("native_cow_budget_no_decoded_charge_on_unadmitted", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
		opts.MemtableMode = "cow_btree"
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
		ids := make([][]byte, docsN)
		docs := make([][]byte, docsN)
		for i := 0; i < docsN; i++ {
			ids[i] = []byte(fmt.Sprintf("d%04d", i))
			docs[i] = []byte(`{"title":"t","body":"b"}`)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
		}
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
		wsLease, err := read.engine.allocator.AdmitNativeBytes(0)
		if err != nil {
			t.Fatalf("AdmitNativeBytes: %v", err)
		}
		defer wsLease.Close()
		var wsCharge uint64
		admit := func(n uint64) error {
			n = memtable.COWAllocationCharge(n)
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
		idxDef, _ := findTextIndex(read.meta.TextIndexes, "lexical")
		snap := read.capture.Snapshot()
		searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
		if err != nil {
			t.Fatalf("newTextV2SearchContext: %v", err)
		}

		// Measure exact maximum temporary source record COW charge across all cold blocks.
		var maxColdSrcCharge uint64
		for g := hotBlockGroups; g < hotBlockGroups+coldBlockGroups; g++ {
			blockStart := uint64(g*docsPerBlock + 1)
			key := encodeTextV2BlockKey(blockStart)
			for _, root := range []string{searchCtx.normBlocksRootName, searchCtx.docMapRootName} {
				found, err := catalog.nativeText.withRecordAdmitted(root, key, nil, func(raw []byte) error {
					if c := memtable.COWAllocationCharge(uint64(len(raw))); c > maxColdSrcCharge {
						maxColdSrcCharge = c
					}
					return nil
				})
				if err != nil || !found {
					t.Fatalf("probe raw block %d in %s found=%v err=%v", blockStart, root, found, err)
				}
			}
		}

		// 1. Oversized empty cache on nativeText: zero bypasses, zero decoded COW charge.
		restoreTiny := setTextV2RewriteBlockCacheTestHook(textV2RewriteBlockCacheMinIndexBytes()/8, nil)
		tinyCache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
		restoreTiny()
		if err != nil {
			t.Fatalf("newTextV2RewriteBlockCacheForCatalog(tiny): %v", err)
		}
		defer tinyCache.close()
		for g := hotBlockGroups; g < hotBlockGroups+4; g++ {
			ord := uint64(g*docsPerBlock + 17)
			if e, ok, err := tinyCache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
				t.Fatalf("native tiny normEntry(%d) ok=%v err=%v", ord, ok, err)
			}
			if e, ok, err := tinyCache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
				t.Fatalf("native tiny docMapEntry(%d) ok=%v err=%v", ord, ok, err)
			}
		}
		if tinyCache.bypasses != 0 || tinyCache.liveCharge != 0 || tinyCache.srcCharge != 0 {
			t.Fatalf("native tiny cache state: bypasses=%d liveCharge=%d srcCharge=%d want all 0",
				tinyCache.bypasses, tinyCache.liveCharge, tinyCache.srcCharge)
		}
		if wantMax := tinyCache.baseCharge + maxColdSrcCharge; tinyCache.peakCowBytes > wantMax {
			t.Fatalf("native tiny peakCowBytes=%d exceeded base+src=%d (unadmitted scan charged decoded slice COW budget)",
				tinyCache.peakCowBytes, wantMax)
		}
		tinyCache.close()

		// 2. TinyLFU-rejected cold scan on nativeText: 4 hot blocks resident, 32 cold misses
		// increment bypasses without ever charging reserveDecoded on COWBudget.
		cap4BlocksNative := textV2RewriteTestCacheCapForBlocks(4, docsPerBlock, 0)
		restoreCap := setTextV2RewriteBlockCacheTestHook(cap4BlocksNative, nil)
		cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
		restoreCap()
		if err != nil {
			t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
		}
		defer cache.close()

		for pass := 0; pass < 6; pass++ {
			for _, ord := range []uint64{1, 129} {
				if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					t.Fatalf("native warm normEntry(%d) ok=%v err=%v", ord, ok, err)
				}
				if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					t.Fatalf("native warm docMapEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
		}
		if cache.count != 4 || cache.bypasses != 0 {
			t.Fatalf("native warmup count=%d bypasses=%d want 4/0", cache.count, cache.bypasses)
		}
		steadyLive := cache.liveCharge
		steadyTotal := cache.baseCharge + cache.slotCharge + cache.nodeCharge + cache.liveCharge
		cache.peakCowBytes = steadyTotal

		for g := hotBlockGroups; g < hotBlockGroups+coldBlockGroups; g++ {
			ord := uint64(g*docsPerBlock + 42)
			if e, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
				t.Fatalf("native cold normEntry(%d) ok=%v err=%v", ord, ok, err)
			}
			if e, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok || e.Ordinal != ord {
				t.Fatalf("native cold docMapEntry(%d) ok=%v err=%v", ord, ok, err)
			}
		}
		if cache.bypasses != uint64(2*coldBlockGroups) || cache.evictions != 0 || cache.count != 4 {
			t.Fatalf("native cold scan bypasses=%d evictions=%d count=%d want %d/0/4",
				cache.bypasses, cache.evictions, cache.count, 2*coldBlockGroups)
		}
		if cache.liveCharge != steadyLive || cache.srcCharge != 0 {
			t.Fatalf("native cold scan liveCharge=%d (want %d) srcCharge=%d (want 0)", cache.liveCharge, steadyLive, cache.srcCharge)
		}
		if wantMax := steadyTotal + maxColdSrcCharge; cache.peakCowBytes > wantMax {
			t.Fatalf("native cold scan peakCowBytes=%d exceeded steady+src=%d (unadmitted scan charged decoded slice COW budget)",
				cache.peakCowBytes, wantMax)
		}
	})
}

func BenchmarkTextV2RewriteBlockCache_ColdScanWorkingSet(b *testing.B) {
	const (
		hotBlockGroups  = 2  // 4 hot validity blocks (2 norm + 2 docmap)
		coldBlockGroups = 32 // 64 cold validity blocks (32 norm + 32 docmap)
		docsPerBlock    = 128
		docsN           = (hotBlockGroups + coldBlockGroups) * docsPerBlock
		scratchCap      = 2048
	)

	populate := func(tb testing.TB, col *Collection) TextIndexDefinition {
		tb.Helper()
		ids := make([][]byte, docsN)
		docs := make([][]byte, docsN)
		for i := 0; i < docsN; i++ {
			ids[i] = []byte(fmt.Sprintf("d%04d", i))
			docs[i] = []byte(`{"title":"t","body":"b"}`)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "title"}, {Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			tb.Fatalf("CreateTextIndex: %v", err)
		}
		return def
	}

	runBench := func(b *testing.B, snap *backenddb.Snapshot, catalog *collectionCatalog, def TextIndexDefinition, prewarmScratch bool) {
		searchCtx, err := newTextV2SearchContext(snap, catalog, def, nil)
		if err != nil {
			b.Fatalf("newTextV2SearchContext: %v", err)
		}
		cacheCap := textV2RewriteTestCacheCapForBlocks(4, docsPerBlock, 0)
		if prewarmScratch {
			cacheCap = textV2RewriteTestCacheCapForBlocks(4, docsPerBlock, scratchCap)
		}
		restore := setTextV2RewriteBlockCacheTestHook(cacheCap, nil)
		cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
		restore()
		if err != nil {
			b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
		}
		defer cache.close()
		if prewarmScratch {
			cache.rawScratch = make([]byte, 0, scratchCap)
			cache.syncRetainedBytes()
		}

		hotOrdinals := [2]uint64{1, 129}
		for pass := 0; pass < 8; pass++ {
			for _, ord := range hotOrdinals {
				if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("warm normEntry(%d) ok=%v err=%v", ord, ok, err)
				}
				if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("warm docMapEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
		}
		if cache.count != 4 {
			b.Fatalf("warmup cache.count=%d want 4", cache.count)
		}

		hitsBefore := cache.hits
		missesBefore := cache.misses
		bypassesBefore := cache.bypasses
		evictionsBefore := cache.evictions

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			// 2 hot lookups (1 norm + 1 docmap) + 2 TinyLFU-rejected cold lookups (1 norm + 1 docmap).
			hotOrd := hotOrdinals[i&1]
			if _, ok, err := cache.normEntry(snap, catalog, searchCtx, hotOrd); err != nil || !ok {
				b.Fatalf("hot normEntry: %v", err)
			}
			if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, hotOrd); err != nil || !ok {
				b.Fatalf("hot docMapEntry: %v", err)
			}
			coldGroup := uint64(hotBlockGroups + (i & (coldBlockGroups - 1)))
			coldOrd := coldGroup*docsPerBlock + 1 + uint64(i&127)
			if _, ok, err := cache.normEntry(snap, catalog, searchCtx, coldOrd); err != nil || !ok {
				b.Fatalf("cold normEntry: %v", err)
			}
			if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, coldOrd); err != nil || !ok {
				b.Fatalf("cold docMapEntry: %v", err)
			}
		}
		b.StopTimer()

		hitsDelta := cache.hits - hitsBefore
		missesDelta := cache.misses - missesBefore
		bypassesDelta := cache.bypasses - bypassesBefore
		evictionsDelta := cache.evictions - evictionsBefore
		if hitsDelta != uint64(2*b.N) || missesDelta != uint64(2*b.N) || bypassesDelta != uint64(2*b.N) || evictionsDelta != 0 {
			b.Fatalf("unexpected cache telemetry: hits=%d misses=%d bypasses=%d evictions=%d want %d/%d/%d/0",
				hitsDelta, missesDelta, bypassesDelta, evictionsDelta, 2*b.N, 2*b.N, 2*b.N)
		}
		b.ReportMetric(float64(missesDelta)/float64(b.N), "cold_misses/op")
		b.ReportMetric(float64(bypassesDelta)/float64(b.N), "bypasses/op")
		b.ReportMetric(100*float64(hitsDelta)/float64(2*b.N), "hot_hit_%")
	}

	b.Run("legacy_inline", func(b *testing.B) {
		d := openTextV2TestDB(b, b.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		def := populate(b, col)
		snap := d.AcquireSnapshot()
		if snap == nil {
			b.Fatal("snapshot nil")
		}
		defer func() { _ = snap.Close() }()
		catalog, err := loadCollectionCatalog(snap, "docs")
		if err != nil || catalog == nil {
			b.Fatalf("loadCollectionCatalog: %v", err)
		}
		runBench(b, snap, catalog, def, true)
	})

	b.Run("native", func(b *testing.B) {
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, b.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.DisableBackgroundPrune = true
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, err := treedb.Open(opts)
		if err != nil {
			b.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		nb, err := d.NativeSemanticBackend()
		if err != nil {
			b.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(nb)
		defer func() { _ = mgr.Close() }()
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			b.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		def := populate(b, col)
		read, err := col.nativeJSON.Capture("docs")
		if err != nil {
			b.Fatalf("Capture: %v", err)
		}
		defer func() { _ = read.Close() }()
		wsLease, err := read.engine.allocator.AdmitNativeBytes(0)
		if err != nil {
			b.Fatalf("AdmitNativeBytes: %v", err)
		}
		defer wsLease.Close()
		var wsCharge uint64
		admit := func(n uint64) error {
			n = memtable.COWAllocationCharge(n)
			if err := wsLease.Resize(wsCharge + n); err != nil {
				return err
			}
			wsCharge += n
			return nil
		}
		catalog, err := newNativeTextCatalog(read, admit)
		if err != nil {
			b.Fatalf("newNativeTextCatalog: %v", err)
		}
		runBench(b, read.capture.Snapshot(), catalog, def, false)
	})
}

type textV2TermStatsTestRecord struct {
	key     []byte
	value   []byte
	deleted bool
}

// textV2TermStatsScramblingIter reuses and scrambles a single backing key/value
// buffer across Next()/Close() to verify UnsafeKey()/UnsafeValue() lifetime
// discipline and EOF it.Error() propagation.
type textV2TermStatsScramblingIter struct {
	iterator.UnsafeIterator
	records []textV2TermStatsTestRecord
	idx     int
	eofErr  error
	keyBuf  []byte
	valBuf  []byte
}

func newTextV2TermStatsScramblingIter(records []textV2TermStatsTestRecord, eofErr error) *textV2TermStatsScramblingIter {
	it := &textV2TermStatsScramblingIter{
		records: records,
		idx:     -1,
		eofErr:  eofErr,
	}
	it.Next()
	return it
}

func (it *textV2TermStatsScramblingIter) scramble() {
	for i := range it.keyBuf {
		it.keyBuf[i] = 0xff
	}
	for i := range it.valBuf {
		it.valBuf[i] = 0xff
	}
}

func (it *textV2TermStatsScramblingIter) Valid() bool {
	return it.idx >= 0 && it.idx < len(it.records)
}

func (it *textV2TermStatsScramblingIter) Next() {
	it.scramble()
	it.idx++
	if !it.Valid() {
		return
	}
	rec := it.records[it.idx]
	it.keyBuf = append(it.keyBuf[:0], rec.key...)
	it.valBuf = append(it.valBuf[:0], rec.value...)
}

func (it *textV2TermStatsScramblingIter) UnsafeKey() []byte   { return it.keyBuf }
func (it *textV2TermStatsScramblingIter) Key() []byte         { return it.keyBuf }
func (it *textV2TermStatsScramblingIter) UnsafeValue() []byte { return it.valBuf }
func (it *textV2TermStatsScramblingIter) Value() []byte       { return it.valBuf }
func (it *textV2TermStatsScramblingIter) IsDeleted() bool {
	return it.Valid() && it.records[it.idx].deleted
}
func (it *textV2TermStatsScramblingIter) Error() error {
	if !it.Valid() {
		return it.eofErr
	}
	return nil
}
func (it *textV2TermStatsScramblingIter) Close() error {
	it.scramble()
	it.idx = len(it.records)
	return nil
}

func TestTextV2RewriteStreamingTermStatsParityAndOrphans(t *testing.T) {
	t.Run("a_mixed_length_terms_zero_alloc_match_and_eof_error", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		longTerm := "longterm_" + strings.Repeat("q", 121) // 130 bytes -> 2-byte canonical uvarint
		// Note P("z") < P("zz") < P("aaa") < P("bbbb") < P(longTerm), whereas
		// Go string order is "aaa" < "bbbb" < longTerm < "z" < "zz".
		if _, err := col.InsertBatch(
			[][]byte{[]byte("d1"), []byte("d2")},
			[][]byte{
				[]byte(fmt.Sprintf(`{"body":"zz aaa z bbbb %s"}`, longTerm)),
				[]byte(`{"body":"zz aaa stale_tok"}`),
			},
		); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		if _, _, err := col.Update([]byte("d2"), func([]byte) ([]byte, bool, error) {
			return []byte(`{"body":"zz bbbb"}`), true, nil
		}); err != nil {
			t.Fatalf("Update d2: %v", err)
		}

		stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
		if err != nil {
			t.Fatalf("RewriteTextIndex: %v", err)
		}
		// 5 live terms + 1 stale_tok purged = 6 terms scanned.
		if stats.Noop || stats.TermsScanned != 6 || stats.TermsRewritten != 5 || stats.TermsPurged != 1 {
			t.Fatalf("unexpected rewrite stats: %+v", stats)
		}
		for _, query := range []string{"z", "zz", "aaa", "bbbb", longTerm} {
			res, err := col.SearchText(TextSearchOptions{
				IndexName:  "lexical",
				Query:      query,
				TopK:       10,
				ResultMode: TextSearchResultModeScoreOnly,
			})
			if err != nil || len(res.Results) == 0 {
				t.Fatalf("SearchText(%q) results=%+v err=%v", query, res.Results, err)
			}
		}

		// Verify 0 heap allocations on matched lookupForPostingTerm and UnsafeKey scrambling safety.
		terms := []string{"z", "zz", "aaa", "bbbb", longTerm}
		records := make([]textV2TermStatsTestRecord, 0, len(terms)+2)
		records = append(records,
			textV2TermStatsTestRecord{key: encodeTextV2FormatKey(), value: []byte{1}},
			textV2TermStatsTestRecord{key: encodeTextV2CorpusStatsKey(), value: []byte{1}},
		)
		prefixes := make([][]byte, len(terms))
		for i, term := range terms {
			k := encodeTextV2TermStatsKey(term)
			prefixes[i] = bytes.Clone(k[2:])
			records = append(records, textV2TermStatsTestRecord{
				key: k,
				value: encodeTextV2TermStatsValue(textV2TermStatsValue{
					StatsGeneration:    1,
					DocumentFrequency:  uint64(i + 1),
					TotalTermFrequency: uint64(i + 2),
					PostingBlockCount:  1,
				}),
			})
		}
		scramblingIt := newTextV2TermStatsScramblingIter(records, nil)
		scramblingIt.keyBuf = make([]byte, 0, 256)
		scramblingIt.valBuf = make([]byte, 0, 64)
		var orphans []textV2RewriteOrphanTermStats
		allocs := testing.AllocsPerRun(100, func() {
			scramblingIt.idx = -1
			scramblingIt.Next()
			cur := textV2RewriteTermStatsCursor{
				it:        scramblingIt,
				formatKey: [2]byte{textV2KeyVersion, textV2KeyKindFormat},
			}
			if err := cur.fillCurrent(); err != nil {
				t.Fatalf("fillCurrent: %v", err)
			}
			for i, p := range prefixes {
				st, err := cur.lookupForPostingTerm(p, &orphans)
				if err != nil || st.DocumentFrequency != uint64(i+1) {
					t.Fatalf("lookup(%d) st=%+v err=%v", i, st, err)
				}
			}
			if err := cur.drainRemaining(&orphans); err != nil {
				t.Fatalf("drainRemaining: %v", err)
			}
		})
		if allocs != 0 || len(orphans) != 0 {
			t.Fatalf("matched lookupForPostingTerm allocs=%v orphans=%d want 0/0", allocs, len(orphans))
		}

		// Verify iterator EOF error is propagated (not misclassified as missing term stats)
		// both inside lookupForPostingTerm and drainRemaining.
		ioErr := errors.New("simulated terms B+Tree read failure")
		errIt := newTextV2TermStatsScramblingIter(records[:3], ioErr) // format + corpus + "z"
		cur := &textV2RewriteTermStatsCursor{
			it:        errIt,
			formatKey: [2]byte{textV2KeyVersion, textV2KeyKindFormat},
		}
		if err := cur.fillCurrent(); err != nil {
			t.Fatalf("fillCurrent before EOF: %v", err)
		}
		if _, err := cur.lookupForPostingTerm(prefixes[1], &orphans); !errors.Is(err, ioErr) {
			t.Fatalf("lookupForPostingTerm EOF err=%v want %v", err, ioErr)
		}
		errIt2 := newTextV2TermStatsScramblingIter(records[:3], ioErr)
		cur2 := &textV2RewriteTermStatsCursor{
			it:        errIt2,
			formatKey: [2]byte{textV2KeyVersion, textV2KeyKindFormat},
		}
		if err := cur2.fillCurrent(); err != nil {
			t.Fatalf("fillCurrent cur2: %v", err)
		}
		orphans = orphans[:0]
		if err := cur2.drainRemaining(&orphans); !errors.Is(err, ioErr) {
			t.Fatalf("drainRemaining EOF err=%v want %v", err, ioErr)
		}
		if len(orphans) != 1 || orphans[0].term != "z" {
			t.Fatalf("orphan copy before scrambling Next() corrupted: %+v", orphans)
		}
	})

	t.Run("b_orphan_posting_block_count_gt_zero_purge", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"aaa mmmm"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		termsRoot := collectionTextV2TermsRootName("docs", "lexical")
		orphanPurgeVal := encodeTextV2TermStatsValue(textV2TermStatsValue{
			StatsGeneration:    1,
			DocumentFrequency:  0,
			TotalTermFrequency: 0,
			PostingBlockCount:  2,
		})
		orphanZeroBlockVal := encodeTextV2TermStatsValue(textV2TermStatsValue{
			StatsGeneration:    1,
			DocumentFrequency:  0,
			TotalTermFrequency: 0,
			PostingBlockCount:  0,
		})
		// "zz" (len 2) sorts BEFORE "aaa" (len 3); "zzzzzz" (len 6) sorts AFTER "mmmm" (len 4).
		mutateTextRootKeysForRewriteTest(t, d, "docs", termsRoot, map[string][]byte{
			string(encodeTextV2TermStatsKey("zz")):     orphanPurgeVal,
			string(encodeTextV2TermStatsKey("zzzzzz")): orphanPurgeVal,
			string(encodeTextV2TermStatsKey("yy")):     orphanZeroBlockVal,
		}, nil)

		stats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
		if err != nil {
			t.Fatalf("RewriteTextIndex: %v", err)
		}
		if stats.Noop || stats.TermsPurged != 2 || stats.TermsScanned != 5 || stats.RootGenerationAfter != stats.RootGenerationBefore+1 {
			t.Fatalf("unexpected orphan purge stats: %+v", stats)
		}
		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			for _, purgedTerm := range []string{"zz", "zzzzzz"} {
				if _, ok, err := collectionGetUnsafeAtCatalogRoot(snap, catalog, termsRoot, encodeTextV2TermStatsKey(purgedTerm)); err != nil || ok {
					t.Fatalf("expected orphan term %q purged: ok=%v err=%v", purgedTerm, ok, err)
				}
			}
			for _, keptTerm := range []string{"aaa", "mmmm", "yy"} {
				if _, ok, err := collectionGetUnsafeAtCatalogRoot(snap, catalog, termsRoot, encodeTextV2TermStatsKey(keptTerm)); err != nil || !ok {
					t.Fatalf("expected term %q retained: ok=%v err=%v", keptTerm, ok, err)
				}
			}
		})
	})

	t.Run("c_malformed_orphan_live_df_error_and_status_precedence", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"aaa"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		termsRoot := collectionTextV2TermsRootName("docs", "lexical")
		mutateTextRootKeysForRewriteTest(t, d, "docs", termsRoot, map[string][]byte{
			string(encodeTextV2TermStatsKey("zzzz")): encodeTextV2TermStatsValue(textV2TermStatsValue{
				StatsGeneration:    1,
				DocumentFrequency:  1,
				TotalTermFrequency: 1,
				PostingBlockCount:  1,
			}),
		}, nil)

		_, err = col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
		if err == nil || !strings.Contains(err.Error(), `term "zzzz" has live stats but no posting blocks`) {
			t.Fatalf("expected malformed orphan df>0 error, got: %v", err)
		}

		// Verify global status-counter validation takes precedence over orphanTerms loop.
		genRoot := collectionTextV2GenerationsRootName("docs", "lexical")
		withTextCatalog(t, d, "docs", func(snap *backenddb.Snapshot, catalog *collectionCatalog) {
			st, ok, err := readTextV2StatusAtRoot(snap, catalog, genRoot)
			if err != nil || !ok {
				t.Fatalf("read status ok=%v err=%v", ok, err)
			}
			st.SealedPostingBlocks = 99
			corruptTextRootValue(t, d, "docs", genRoot, encodeTextV2StatusKey(), encodeTextV2IndexStatusValue(st))
		})
		_, err = col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
		if err == nil || !strings.Contains(err.Error(), "do not match scanned posting blocks") {
			t.Fatalf("expected status counter mismatch precedence before orphan check, got: %v", err)
		}
	})

	t.Run("d_missing_term_stats_for_live_posting_term", func(t *testing.T) {
		d := openTextV2TestDB(t, t.TempDir(), false)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"zz aaa zzzz"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		termsRoot := collectionTextV2TermsRootName("docs", "lexical")
		mutateTextRootKeysForRewriteTest(t, d, "docs", termsRoot, nil, [][]byte{
			encodeTextV2TermStatsKey("aaa"),
		})

		_, err = col.RewriteTextIndex("lexical", TextIndexRewriteOptions{})
		if err == nil || !strings.Contains(err.Error(), `term "aaa" has current postings but missing term stats`) {
			t.Fatalf("expected missing term stats error for aaa, got: %v", err)
		}
	})

	t.Run("e_non_canonical_overlong_uvarint_term_stats_key_rejected", func(t *testing.T) {
		for _, sub := range []struct {
			name   string
			badKey []byte
		}{
			{
				name: "trailing_term_stats_overlong_uvarint",
				// Length 3 encoded as 2-byte overlong uvarint [0x83, 0x00] instead of [0x03].
				badKey: []byte{textV2KeyVersion, textV2KeyKindTermStats, 0x83, 0x00, 'x', 'y', 'z'},
			},
			{
				name: "field_stats_overlong_uvarint_before_term_stats",
				// Length 4 encoded as 2-byte overlong uvarint [0x84, 0x00] on FieldStats (0x03 < 0x04).
				badKey: []byte{textV2KeyVersion, textV2KeyKindFieldStats, 0x84, 0x00, 'b', 'o', 'd', 'y'},
			},
		} {
			t.Run(sub.name, func(t *testing.T) {
				d := openTextV2TestDB(t, t.TempDir(), false)
				defer func() { _ = d.Close() }()
				mgr := NewCollectionManager(d)
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("docs")
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				if _, err := col.Insert([]byte("d1"), []byte(`{"body":"abc"}`)); err != nil {
					t.Fatalf("Insert: %v", err)
				}
				def := TextIndexDefinition{
					Name:    "lexical",
					Version: TextIndexVersionV2,
					Fields:  []TextIndexField{{Field: "body"}},
				}
				if _, _, err := col.CreateTextIndex(def); err != nil {
					t.Fatalf("CreateTextIndex: %v", err)
				}
				termsRoot := collectionTextV2TermsRootName("docs", "lexical")
				mutateTextRootKeysForRewriteTest(t, d, "docs", termsRoot, map[string][]byte{
					string(sub.badKey): encodeTextV2TermStatsValue(textV2TermStatsValue{
						StatsGeneration:    1,
						DocumentFrequency:  0,
						TotalTermFrequency: 0,
						PostingBlockCount:  1,
					}),
				}, nil)

				_, err = col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true})
				if err == nil || !strings.Contains(err.Error(), "non-canonical text-v2 stats key") {
					t.Fatalf("expected non-canonical text-v2 stats key rejection, got: %v", err)
				}
			})
		}
	})

	t.Run("f_native_cow_max_terms_exhaustion_during_trailing_orphan_drain", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileNoWALFast, t.TempDir())
		opts.MemtableMode = "cow_btree"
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
		if _, err := col.Insert([]byte("d1"), []byte(`{"body":"aaa bbb"}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		def := TextIndexDefinition{
			Name:    "lexical",
			Version: TextIndexVersionV2,
			Fields:  []TextIndexField{{Field: "body"}},
		}
		if _, _, err := col.CreateTextIndex(def); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		termsRoot := collectionTextV2TermsRootName("docs", "lexical")
		orphanVal := encodeTextV2TermStatsValue(textV2TermStatsValue{
			StatsGeneration:    1,
			DocumentFrequency:  0,
			TotalTermFrequency: 0,
			PostingBlockCount:  1,
		})
		// Inject 2 trailing orphans ("cccc", "dddd") sorting after "aaa" and "bbb":
		// |V_postings| == 2 <= MaxTerms(3) < |V_terms| == 4, so "aaa" and "bbb"
		// stage mutations into native COW tables before drainRemaining() hits MaxTerms.
		textV2ForwardPublishRecord(t, col, termsRoot, encodeTextV2TermStatsKey("cccc"), orphanVal)
		textV2ForwardPublishRecord(t, col, termsRoot, encodeTextV2TermStatsKey("dddd"), orphanVal)

		if err := b.JoinNativeSemanticCleanup(); err != nil {
			t.Fatalf("JoinNativeSemanticCleanup: %v", err)
		}
		baselineStats := budget.Stats()

		// 1. Direct buildTextV2RewritePlan under native COW catalog: verify tables are
		// already reset and change flags cleared inside markBudgetExhausted(), and
		// repeated runs after warming COWBudget's parked idle-read scratch slot retain
		// zero additional ReservedBytes or ExternalLeases.
		runDirectExhausted := func() {
			read, err := col.nativeJSON.Capture("docs")
			if err != nil {
				t.Fatalf("Capture: %v", err)
			}
			defer func() {
				if err := read.Close(); err != nil {
					t.Errorf("read.Close: %v", err)
				}
			}()
			wsLease, err := read.engine.allocator.AdmitNativeBytes(0)
			if err != nil {
				t.Fatalf("AdmitNativeBytes: %v", err)
			}
			defer wsLease.Close()
			var wsCharge uint64
			admit := func(n uint64) error {
				n = memtable.COWAllocationCharge(n)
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
			idxDef, ok := findTextIndex(read.meta.TextIndexes, "lexical")
			if !ok {
				t.Fatal("missing lexical index")
			}
			plan, err := buildTextV2RewritePlan(
				context.Background(),
				read.capture.Snapshot(),
				catalog,
				idxDef,
				TextIndexRewriteOptions{Force: true, MaxTerms: 3},
				nil,
			)
			if err != nil {
				t.Fatalf("buildTextV2RewritePlan: %v", err)
			}
			if !plan.stats.BudgetExhausted || plan.stats.BudgetExhaustedReason != TextIndexRewriteBudgetReasonMaxTerms {
				t.Fatalf("expected MaxTerms exhaustion in drainRemaining, got stats=%+v", plan.stats)
			}
			if plan.postingChanged || plan.termsChanged || plan.tombChanged || plan.statusChanged {
				t.Fatalf("markBudgetExhausted left dirty change flags: posting=%v terms=%v tomb=%v status=%v",
					plan.postingChanged, plan.termsChanged, plan.tombChanged, plan.statusChanged)
			}
			if plan.postingBlocksTable.Len() != 0 || plan.termsTable.Len() != 0 {
				t.Fatalf("markBudgetExhausted leaked staged COW table mutations: postingLen=%d termsLen=%d",
					plan.postingBlocksTable.Len(), plan.termsTable.Len())
			}
		}
		// Pass 0 warms COWBudget's 1-slot parked idle-read scratch; pass 1 must add 0 bytes/leases.
		runDirectExhausted()
		if err := b.JoinNativeSemanticCleanup(); err != nil {
			t.Fatalf("JoinNativeSemanticCleanup after warm direct plan: %v", err)
		}
		baselineStats = budget.Stats()
		runDirectExhausted()
		if err := b.JoinNativeSemanticCleanup(); err != nil {
			t.Fatalf("JoinNativeSemanticCleanup after second direct plan: %v", err)
		}
		if afterDirect := budget.Stats(); afterDirect.ReservedBytes != baselineStats.ReservedBytes || afterDirect.ExternalLeases != baselineStats.ExternalLeases {
			t.Fatalf("native COW workspace leaked after direct plan: before=%+v after=%+v", baselineStats, afterDirect)
		}

		// 2. Public RewriteTextIndex with MaxTerms=3 leaves storage & COW budget untouched.
		beforeStorage, err := col.TextIndexStorageStats("lexical")
		if err != nil {
			t.Fatalf("TextIndexStorageStats before: %v", err)
		}
		exhaustedStats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true, MaxTerms: 3})
		if err != nil {
			t.Fatalf("public RewriteTextIndex(MaxTerms=3): %v", err)
		}
		if !exhaustedStats.Noop || !exhaustedStats.BudgetExhausted || exhaustedStats.BudgetExhaustedReason != TextIndexRewriteBudgetReasonMaxTerms {
			t.Fatalf("unexpected public MaxTerms=3 stats: %+v", exhaustedStats)
		}
		if err := b.JoinNativeSemanticCleanup(); err != nil {
			t.Fatalf("JoinNativeSemanticCleanup after public MaxTerms=3: %v", err)
		}
		if afterPublic := budget.Stats(); afterPublic.ReservedBytes != baselineStats.ReservedBytes || afterPublic.ExternalLeases != baselineStats.ExternalLeases {
			t.Fatalf("native COW workspace leaked after public MaxTerms=3: before=%+v after=%+v", baselineStats, afterPublic)
		}
		midStorage, err := col.TextIndexStorageStats("lexical")
		if err != nil || midStorage.V2RootGeneration != beforeStorage.V2RootGeneration {
			t.Fatalf("MaxTerms=3 exhaustion mutated root generation: before=%+v mid=%+v err=%v", beforeStorage, midStorage, err)
		}

		// 3. Raising MaxTerms to 4 succeeds and purges both trailing orphans.
		okStats, err := col.RewriteTextIndex("lexical", TextIndexRewriteOptions{Force: true, MaxTerms: 4})
		if err != nil {
			t.Fatalf("public RewriteTextIndex(MaxTerms=4): %v", err)
		}
		if okStats.Noop || okStats.BudgetExhausted || okStats.TermsScanned != 4 || okStats.TermsRewritten != 2 || okStats.TermsPurged != 2 {
			t.Fatalf("unexpected public MaxTerms=4 stats: %+v", okStats)
		}
	})
}

func BenchmarkBuildTextV2RewritePlan_TermStatsStreaming(b *testing.B) {
	const (
		distinctTerms = 20000
		termsPerDoc   = 20
		docsN         = distinctTerms / termsPerDoc
	)
	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, b.TempDir())
	opts.DisableBackgroundPrune = true
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open db: %v", err)
	}
	defer func() { _ = cleanup() }()

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	prefixes := [4]string{
		"t",
		"term",
		"ident_sym",
		"qualified_package_symbol",
	}
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	var bodyBuf strings.Builder
	for docIdx := 0; docIdx < docsN; docIdx++ {
		ids[docIdx] = []byte(fmt.Sprintf("doc-%04d", docIdx))
		bodyBuf.Reset()
		baseTerm := docIdx * termsPerDoc
		for k := 0; k < termsPerDoc; k++ {
			if k > 0 {
				bodyBuf.WriteByte(' ')
			}
			tIdx := baseTerm + k
			fmt.Fprintf(&bodyBuf, "%s%05d", prefixes[tIdx&3], tIdx)
		}
		docs[docIdx] = []byte(fmt.Sprintf(`{"body":%q}`, bodyBuf.String()))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "body"}},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil || catalog == nil {
		b.Fatalf("loadCollectionCatalog: cat=%v err=%v", catalog, err)
	}
	idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		b.Fatal("missing lexical index")
	}

	var last TextIndexRewriteStats
	ctx := context.Background()
	rewriteOpts := TextIndexRewriteOptions{Force: true}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan, err := buildTextV2RewritePlan(ctx, snap, catalog, idxDef, rewriteOpts, nil)
		if err != nil {
			b.Fatalf("buildTextV2RewritePlan: %v", err)
		}
		last = plan.stats
		resetTextV2RewritePlanTables(plan)
	}
	b.StopTimer()
	if last.TermsScanned != distinctTerms || last.TermsRewritten != distinctTerms {
		b.Fatalf("unexpected benchmark rewrite term counts: scanned=%d rewritten=%d want %d/%d",
			last.TermsScanned, last.TermsRewritten, distinctTerms, distinctTerms)
	}
	b.ReportMetric(float64(last.TermsScanned), "terms_scanned/op")
	b.ReportMetric(float64(last.TermsRewritten), "terms_rewritten/op")
}
