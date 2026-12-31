package collections

import (
	"context"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
)

// BenchmarkScanTextV2PostingRewriteTerms_MultiBlockSteadyState benchmarks
// steady-state buildTextV2RewritePlan / scanTextV2PostingRewriteTerms passes
// over a multi-block, multi-field corpus with both shared high-posting terms
// (exercising entries, live, liveByOrd, freqSpans, freqSlab, decodeScratch,
// oldKeys, keySlab, keySpans) and single-block terms.
//
// Kept free of new unexported pool symbols so it can be overlaid cleanly onto
// base origin/main for alternating A/B benchmarking.
func BenchmarkScanTextV2PostingRewriteTerms_MultiBlockSteadyState(b *testing.B) {
	const (
		docsN          = 400
		sharedTermCnt  = 32
		extraMicroDocs = 24
		updateDocs     = 40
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

	var sharedAll strings.Builder
	for tIdx := 0; tIdx < sharedTermCnt; tIdx++ {
		if tIdx > 0 {
			sharedAll.WriteByte(' ')
		}
		fmt.Fprintf(&sharedAll, "hubterm_%02d", tIdx)
	}
	sharedStr := sharedAll.String()

	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
		docs[i] = []byte(fmt.Sprintf(
			`{"f0":%q,"f1":%q,"f2":"%s unique_%04d","f3":%q}`,
			sharedStr, sharedStr, sharedStr, i, sharedStr,
		))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields: []TextIndexField{
			{Field: "f0"}, {Field: "f1"}, {Field: "f2"}, {Field: "f3"},
		},
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		b.Fatalf("CreateTextIndex: %v", err)
	}

	// Individual inserts create distinct micro posting blocks on every shared term.
	for i := 0; i < extraMicroDocs; i++ {
		if _, err := col.Insert(
			[]byte(fmt.Sprintf("doc-micro-%03d", i)),
			[]byte(fmt.Sprintf(`{"f0":%q,"f1":%q,"f2":%q,"f3":"micro_%03d"}`, sharedStr, sharedStr, sharedStr, i)),
		); err != nil {
			b.Fatalf("Insert micro(%d): %v", i, err)
		}
	}
	// Updates introduce stale postings so multi-block dedup & stale purging run.
	for i := 0; i < updateDocs; i++ {
		replacement := []byte(fmt.Sprintf(`{"f0":%q,"f1":"updated_%03d","f2":%q,"f3":%q}`, sharedStr, i, sharedStr, sharedStr))
		if _, _, err := col.Update(
			[]byte(fmt.Sprintf("doc-%04d", i)),
			func([]byte) ([]byte, bool, error) { return replacement, true, nil },
		); err != nil {
			b.Fatalf("Update(%d): %v", i, err)
		}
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

	ctx := context.Background()
	rewriteOpts := TextIndexRewriteOptions{Force: true}

	// Warm one steady-state pass before timing.
	warmPlan, err := buildTextV2RewritePlan(ctx, snap, catalog, idxDef, rewriteOpts, nil)
	if err != nil {
		b.Fatalf("warmup buildTextV2RewritePlan: %v", err)
	}
	resetTextV2RewritePlanTables(warmPlan)

	var last TextIndexRewriteStats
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

	if last.TermsScanned < sharedTermCnt || last.PostingBlocksRead <= last.TermsScanned || last.LivePostingsRetained == 0 || last.StalePostingsPurged == 0 {
		b.Fatalf("unexpected multi-block benchmark stats: %+v", last)
	}
	b.ReportMetric(float64(last.TermsScanned), "terms_scanned/op")
	b.ReportMetric(float64(last.PostingBlocksRead), "blocks_read/op")
	b.ReportMetric(float64(last.PostingsRead), "postings_read/op")
}
