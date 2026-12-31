package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/internal/remotecolumn"
	"treedb.dev/internal/typedcolumn"
)

func build105ColumnSpecsForTest() []ColumnStoreColumn {
	cols := make([]ColumnStoreColumn, 0, 105)
	cols = append(cols,
		ColumnStoreColumn{Name: "day", Path: "day", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "counter_id", Path: "counter_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "amount", Path: "amount", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "region_id", Path: "region_id", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "is_refresh", Path: "is_refresh", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "referer", Path: "referer", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		ColumnStoreColumn{Name: "title", Path: "title", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	)
	for len(cols) < 105 {
		idx := len(cols)
		name := fmt.Sprintf("extra_col_%03d", idx)
		switch idx % 4 {
		case 0:
			cols = append(cols, ColumnStoreColumn{
				Name:      name,
				Path:      name,
				ValueType: ColumnStoreValueInt64,
				Nullable:  true,
				Owner:     TypedStorageOwnerColumnPart,
			})
		case 1:
			cols = append(cols, ColumnStoreColumn{
				Name:       name,
				Path:       name,
				ValueType:  ColumnStoreValueString,
				Dictionary: true,
				Nullable:   true,
				Owner:      TypedStorageOwnerColumnPart,
			})
		case 2:
			cols = append(cols, ColumnStoreColumn{
				Name:      name,
				Path:      name,
				ValueType: ColumnStoreValueDouble,
				Nullable:  true,
				Owner:     TypedStorageOwnerColumnPart,
			})
		default:
			cols = append(cols, ColumnStoreColumn{
				Name:      name,
				Path:      name,
				ValueType: ColumnStoreValueBool,
				Nullable:  true,
				Owner:     TypedStorageOwnerColumnPart,
			})
		}
	}
	return cols
}

func open105ColMultiSegmentTestCollection(tb testing.TB, name string, parts, rowsPerPart int) (*Collection, string, func()) {
	tb.Helper()
	dir := tb.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() {
		_ = d.Close()
		cleanup()
	}
	mgr := NewCollectionManager(d)
	colOpts := CollectionOptions{
		DocumentFormat: DocumentFormatJSON,
		PrimaryLayout:  PrimaryLayoutColumnShredded,
		ColumnStore: &ColumnStoreConfig{
			Enabled:         true,
			RetainedPayload: ColumnRetainedPayloadNonColumn,
			ProfileSupport:  ColumnStoreProfileBenchmarkRelaxed,
			Columns:         build105ColumnSpecsForTest(),
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		done()
		tb.Fatalf("OpenCollection: %v", err)
	}

	titles := []string{"Search Results", "Home Page", "Checkout", ""}
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	for p := 0; p < parts; p++ {
		for r := 0; r < rowsPerPart; r++ {
			granule := r / 8192
			day := (int64(1) << 33) + int64(p*100+granule)
			counterID := int64(10 + (r % 32))
			if r == 0 {
				// Prevent block-cache int64 narrowing so ZeroCopyGranules borrows directly.
				counterID += int64(1) << 34
			}
			amount := (int64(1) << 33) + int64((p+1)*1000+(r%97)*3)
			regionID := 100 + (p % 10)
			score := float64(p+1) + float64(r%50)*0.5
			refresh := (p+r)%2 == 0
			url := fmt.Sprintf("https://bench.example/p%02d/item-%03d", p, r%128)
			ref := fmt.Sprintf("https://ref.example/g%02d/%02d", granule, r%32)
			title := titles[(p+r)%len(titles)]
			ids[r] = []byte(fmt.Sprintf("p%02d-r%06d", p, r))
			if (p+r)%7 == 0 {
				docs[r] = []byte(fmt.Sprintf(
					`{"day":%d,"counter_id":%d,"amount":%d,"region_id":%d,"score":%.1f,"is_refresh":%t,"url":%q,"referer":null}`,
					day, counterID, amount, regionID, score, refresh, url,
				))
			} else {
				docs[r] = []byte(fmt.Sprintf(
					`{"day":%d,"counter_id":%d,"amount":%d,"region_id":%d,"score":%.1f,"is_refresh":%t,"url":%q,"referer":%q,"title":%q}`,
					day, counterID, amount, regionID, score, refresh, url, ref, title,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, d.ColumnAssetRootDir(), done
}

func TestProjectedScanSchemaBundleCache_ReuseSchemaEvolutionDDLAndCollisionSafety(t *testing.T) {
	cols105 := build105ColumnSpecsForTest()
	cfg := ColumnStoreConfig{
		Enabled:         true,
		RetainedPayload: ColumnRetainedPayloadNonColumn,
		Columns:         cols105,
	}
	cfg.SchemaHash = hashColumnStoreSchema(&cfg)

	b1 := lookupOrBuildProjectedScanSchemaBundle(&cfg)
	ctx1, err := b1.projectedSchemaContext()
	if err != nil || ctx1 == nil {
		t.Fatalf("projectedSchemaContext: ctx=%v err=%v", ctx1, err)
	}
	if len(b1.fields) != 105 || len(b1.fieldByName) < 105 {
		t.Fatalf("unexpected bundle field counts: fields=%d map=%d", len(b1.fields), len(b1.fieldByName))
	}

	// Warm hit must return identical bundle & schemaCtx with 0 heap allocations.
	allocs := testing.AllocsPerRun(100, func() {
		b2 := lookupOrBuildProjectedScanSchemaBundle(&cfg)
		ctx2, err2 := b2.projectedSchemaContext()
		if b2 != b1 || ctx2 != ctx1 || err2 != nil {
			t.Fatalf("warm bundle mismatch: b2=%p want %p, ctx2=%p want %p, err=%v", b2, b1, ctx2, ctx1, err2)
		}
	})
	if allocs != 0 {
		t.Fatalf("warm lookupOrBuildProjectedScanSchemaBundle allocs=%v want 0", allocs)
	}

	// allowSchemaEvolution=true (RetainedPayloadFull) must NOT alias allowSchemaEvolution=false.
	cfgFull := cfg
	cfgFull.RetainedPayload = ColumnRetainedPayloadFull
	cfgFull.SchemaHash = hashColumnStoreSchema(&cfgFull)
	bFull := lookupOrBuildProjectedScanSchemaBundle(&cfgFull)
	ctxFull, err := bFull.projectedSchemaContext()
	if err != nil || ctxFull == nil {
		t.Fatalf("ctxFull err=%v", err)
	}
	if bFull == b1 || ctxFull.digest == ctx1.digest {
		t.Fatalf("allowSchemaEvolution=true bundle aliased non-evolution bundle or digest")
	}

	// Adversarial synthetic SchemaHash collision / un-rehashed mutation MUST never return stale schema!
	cfgCollision := cfg
	mutCols := make([]ColumnStoreColumn, len(cols105))
	copy(mutCols, cols105)
	mutCols[len(mutCols)-1].Name = "renamed_after_ddl"
	mutCols[len(mutCols)-1].Path = "renamed_after_ddl"
	cfgCollision.Columns = mutCols
	// Intentionally keep identical cfgCollision.SchemaHash == cfg.SchemaHash!
	bColl := lookupOrBuildProjectedScanSchemaBundle(&cfgCollision)
	if bColl == b1 {
		t.Fatalf("expected structural column check to reject synthetic SchemaHash collision")
	}
	if _, ok := bColl.fieldByName["renamed_after_ddl"]; !ok {
		t.Fatalf("collision bundle missing renamed_after_ddl")
	}
	if _, ok := bColl.fieldByName["extra_col_104"]; ok {
		t.Fatalf("collision bundle retained stale extra_col_104")
	}

	// RLS fieldByPath lazy helper must detect ambiguous document paths fail-closed.
	ambigCfg := ColumnStoreConfig{
		Enabled: true,
		Columns: []ColumnStoreColumn{
			{Name: "c1", Path: "tenant.id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "c2", Path: "tenant.id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		},
	}
	ambigBundle := lookupOrBuildProjectedScanSchemaBundle(&ambigCfg)
	_, ambig := ambigBundle.rlsFieldsByPath()
	if !ambig["tenant.id"] {
		t.Fatalf("expected ambiguous RLS path tenant.id to be flagged")
	}

	// Shard capacity eviction (> maxProjectedScanSchemaEntriesPerShard in a single shard) stays safe.
	for k := 0; k < maxProjectedScanSchemaEntriesPerShard*3; k++ {
		c := ColumnStoreConfig{
			Enabled: true,
			Columns: []ColumnStoreColumn{
				{Name: fmt.Sprintf("evict_col_%d", k), Path: fmt.Sprintf("evict_col_%d", k), ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			SchemaHash: uint64(k) * projectedScanSchemaCacheShardCount, // force same shard
		}
		eb := lookupOrBuildProjectedScanSchemaBundle(&c)
		if _, ok := eb.fieldByName[fmt.Sprintf("evict_col_%d", k)]; !ok {
			t.Fatalf("eviction test k=%d returned wrong schema bundle", k)
		}
	}

	// Byte-budget eviction and oversized-schema non-retention:
	// 1) A single oversized schema (> maxProjectedScanSchemaShardRetainedBytes) must be
	//    returned to the caller without poisoning shard.entries or shard.latest.
	// 2) Multiple wide schemas in the same shard must keep shard.retainedBytes <= budget.
	wideCols := make([]ColumnStoreColumn, 2400)
	for i := range wideCols {
		n := fmt.Sprintf("oversized_schema_col_%04d", i)
		wideCols[i] = ColumnStoreColumn{Name: n, Path: n, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart}
	}
	oversizedCfg := ColumnStoreConfig{
		Enabled:    true,
		Columns:    wideCols,
		SchemaHash: 0x1234_0000,
	}
	oversizedBundle := lookupOrBuildProjectedScanSchemaBundle(&oversizedCfg)
	if oversizedBundle.estimatedBytes <= maxProjectedScanSchemaShardRetainedBytes {
		t.Fatalf("expected oversized bundle (%d B) > %d B", oversizedBundle.estimatedBytes, maxProjectedScanSchemaShardRetainedBytes)
	}
	oversizedShardIdx := (oversizedCfg.SchemaHash ^ (oversizedCfg.SchemaHash >> 32) ^ uint64(len(oversizedCfg.Columns))) & (projectedScanSchemaCacheShardCount - 1)
	oversizedShard := &globalProjectedScanSchemaCache.shards[oversizedShardIdx]
	if oversizedShard.latest.Load() == oversizedBundle {
		t.Fatalf("oversized schema bundle must not be retained in shard.latest")
	}
	oversizedShard.mu.RLock()
	_, inShardMap := oversizedShard.entries[oversizedBundle.key]
	oversizedShard.mu.RUnlock()
	if inShardMap {
		t.Fatalf("oversized schema bundle must not be retained in shard.entries")
	}

	medColsBase := make([]ColumnStoreColumn, 450)
	for i := range medColsBase {
		n := fmt.Sprintf("med_col_%04d", i)
		medColsBase[i] = ColumnStoreColumn{Name: n, Path: n, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart}
	}
	for k := 0; k < 8; k++ {
		colsCopy := make([]ColumnStoreColumn, len(medColsBase))
		copy(colsCopy, medColsBase)
		colsCopy[0].Name = fmt.Sprintf("med_head_%d", k)
		colsCopy[0].Path = colsCopy[0].Name
		mc := ColumnStoreConfig{
			Enabled:    true,
			Columns:    colsCopy,
			SchemaHash: uint64(len(colsCopy)) + uint64(k*projectedScanSchemaCacheShardCount),
		}
		mb := lookupOrBuildProjectedScanSchemaBundle(&mc)
		if _, ok := mb.fieldByName[colsCopy[0].Name]; !ok {
			t.Fatalf("medium budget test k=%d missing head col", k)
		}
		sIdx := (mc.SchemaHash ^ (mc.SchemaHash >> 32) ^ uint64(len(mc.Columns))) & (projectedScanSchemaCacheShardCount - 1)
		sh := &globalProjectedScanSchemaCache.shards[sIdx]
		sh.mu.RLock()
		rb := sh.retainedBytes
		sh.mu.RUnlock()
		if rb < 0 || rb > maxProjectedScanSchemaShardRetainedBytes {
			t.Fatalf("shard %d retainedBytes=%d out of bounds [0, %d]", sIdx, rb, maxProjectedScanSchemaShardRetainedBytes)
		}
	}

	// End-to-end live schema evolution via ReconcileColumnSidecars: pre-evolution
	// scan warms cache, DDL adds evolved columns, post-DDL scan immediately
	// resolves newly added columns across both pre-evolution and post-evolution parts!
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	baseCols := evolveSidecarBaseColumns()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "evolve_cache_test",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{Columns: baseCols},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(evolve_cache_test): %v", err)
	}
	col, err := mgr.OpenCollection("evolve_cache_test")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	preDoc, _ := json.Marshal(map[string]any{
		"row_id":    1,
		"tenant_id": "t1",
		"kind":      "span",
		"time_us":   100,
		"op_name":   "pre_op",
	})
	if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{preDoc}); err != nil {
		t.Fatalf("InsertBatch pre-evolve: %v", err)
	}
	// Warm scan before DDL; querying op_name before reconciliation must fail closed.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "kind"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); err != nil {
		t.Fatalf("pre-DDL scan: %v", err)
	}
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"op_name"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); err == nil {
		t.Fatalf("expected undeclared op_name before DDL to fail closed")
	}

	// Evolve schema via ReconcileColumnSidecars and insert a post-evolution part.
	if added, err := col.ReconcileColumnSidecars(evolveSidecarAddedColumns()); err != nil || added != len(evolveSidecarAddedColumns()) {
		t.Fatalf("ReconcileColumnSidecars: added=%d err=%v", added, err)
	}
	postDoc, _ := json.Marshal(map[string]any{
		"row_id":      2,
		"tenant_id":   "t1",
		"kind":        "span",
		"time_us":     200,
		"op_name":     "post_op",
		"cost_source": "gpu",
	})
	if _, err := col.InsertBatch([][]byte{[]byte("d2")}, [][]byte{postDoc}); err != nil {
		t.Fatalf("InsertBatch post-evolve: %v", err)
	}

	gotOps := make(map[string]int)
	var mu sync.Mutex
	stats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name", "cost_source"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for r := 0; r < batch.Rows; r++ {
			s, valid, _ := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
			if valid {
				gotOps[s]++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("post-DDL scan: %v", err)
	}
	if stats.RowsScanned != 2 || gotOps["pre_op"] != 1 || gotOps["post_op"] != 1 {
		t.Fatalf("post-DDL rows=%d ops=%v want 2 rows with pre_op=1, post_op=1", stats.RowsScanned, gotOps)
	}
}

func TestColumnPhysicalAssetReadCache_InlineSlotsAndMultiSegmentOverflow(t *testing.T) {
	// 6 parts -> 6 distinct .tca segment files (exceeding the [4] inline array!).
	const (
		numParts    = 6
		rowsPerPart = 4096
	)
	col, rootDir, cleanup := open105ColMultiSegmentTestCollection(t, "multi_seg_6", numParts, rowsPerPart)
	defer cleanup()

	ctx := context.Background()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	if len(view.TypedColumnPartRefs) != numParts {
		t.Fatalf("TypedColumnPartRefs=%d want %d", len(view.TypedColumnPartRefs), numParts)
	}

	seenFileIDs := make(map[uint32]bool, numParts)
	for _, tr := range view.TypedColumnPartRefs {
		seenFileIDs[tr.Ref.FileID] = true
	}
	if len(seenFileIDs) != numParts {
		t.Fatalf("expected %d distinct segment FileIDs, got %d (%v)", numParts, len(seenFileIDs), seenFileIDs)
	}

	isolatedPool := newColumnAssetMmapSegmentPool(32, 256<<20)
	defer func() { _ = isolatedPool.Close() }()

	rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheForView: %v", err)
	}
	rc.returnViews = true
	rc.mmapPool = isolatedPool

	// Touch first 4 segments -> must stay 100% inline (rc.files == nil) and keep stable reader pointers.
	var firstFourReaders [4]*columnPhysicalAssetSegmentReader
	for i := 0; i < 4; i++ {
		r, err := rc.fileForRef(view.TypedColumnPartRefs[i].Ref)
		if err != nil {
			t.Fatalf("fileForRef(%d): %v", i, err)
		}
		firstFourReaders[i] = r
		if !rc.inlineFiles[i].used || rc.inlineFiles[i].id != view.TypedColumnPartRefs[i].Ref.FileID {
			t.Fatalf("slot %d not populated as expected: %+v", i, rc.inlineFiles[i])
		}
		if r != &rc.inlineFiles[i].r {
			t.Fatalf("slot %d reader pointer %p != inline slot %p", i, r, &rc.inlineFiles[i].r)
		}
		if i2MmapPoolPlatformSupportsMmap() && r.poolLease != &r.poolLeaseStorage {
			t.Fatalf("slot %d poolLease %p != inline poolLeaseStorage %p", i, r.poolLease, &r.poolLeaseStorage)
		}
	}
	if rc.files != nil {
		t.Fatalf("expected rc.files == nil for <= 4 segments, got len=%d", len(rc.files))
	}
	if rc.file != &rc.inlineFiles[0].r || rc.fileID != view.TypedColumnPartRefs[0].Ref.FileID {
		t.Fatalf("expected rc.file to alias inline slot 0")
	}

	// Hit checks on all 4 inline slots must allocate 0 bytes and increment hits.
	hitsBefore := rc.hits
	hitAllocs := testing.AllocsPerRun(50, func() {
		for i := 0; i < 4; i++ {
			r, err := rc.fileForRef(view.TypedColumnPartRefs[i].Ref)
			if err != nil || r != firstFourReaders[i] {
				t.Fatalf("inline hit %d err=%v r=%p", i, err, r)
			}
		}
	})
	if hitAllocs != 0 {
		t.Fatalf("inline fileForRef hit allocs=%v want 0", hitAllocs)
	}
	if rc.hits <= hitsBefore {
		t.Fatalf("expected rc.hits to advance")
	}

	// Touch segments 5 and 6 -> overflows into rc.files WITHOUT moving inline reader addresses!
	for i := 4; i < numParts; i++ {
		r, err := rc.fileForRef(view.TypedColumnPartRefs[i].Ref)
		if err != nil || r == nil {
			t.Fatalf("overflow fileForRef(%d): r=%v err=%v", i, r, err)
		}
	}
	if len(rc.files) != 2 {
		t.Fatalf("expected 2 overflow entries in rc.files, got %d", len(rc.files))
	}
	for i := 0; i < 4; i++ {
		if &rc.inlineFiles[i].r != firstFourReaders[i] {
			t.Fatalf("inline slot %d address changed", i)
		}
	}

	// Close must release all 6 pool leases and scrub inline + overflow state.
	if err := rc.close(); err != nil {
		t.Fatalf("rc.close: %v", err)
	}
	if rc.file != nil || rc.fileID != 0 || len(rc.files) != 0 {
		t.Fatalf("rc not scrubbed after close: file=%v fileID=%d files=%d", rc.file, rc.fileID, len(rc.files))
	}
	for i := range rc.inlineFiles {
		if rc.inlineFiles[i].used || rc.inlineFiles[i].id != 0 || rc.inlineFiles[i].r.poolLease != nil || rc.inlineFiles[i].r.mmap != nil {
			t.Fatalf("inline slot %d not scrubbed after close: %+v", i, rc.inlineFiles[i])
		}
	}
	if st := isolatedPool.stats(); st.ActiveRefs != 0 {
		t.Fatalf("expected isolatedPool ActiveRefs=0 after rc.close(), got %d", st.ActiveRefs)
	}
	// Bounded overflow map (peak 2 <= 64) is retained across close + worker pool release.
	retainedSmall := retainProjectedWorkerReadCache(&rc)
	if retainedSmall.files == nil || retainedSmall.filesPeakLen != 2 {
		t.Fatalf("expected bounded overflow map to be retained with peak=2, got files=%v peak=%d", retainedSmall.files != nil, retainedSmall.filesPeakLen)
	}

	// Regression test for remote segment readers (which do not increment fileOpens):
	// opening > maxPooledProjectedReadCacheOverflowFiles remote segments (4 inline + 65 overflow)
	// must drop the oversized backing map on worker release even after rc.close() empties len(rc.files).
	t.Run("OversizedRemoteReaderOverflowMapDroppedOnPoolRelease", func(t *testing.T) {
		remoteRC, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheForView(remote): %v", err)
		}
		const totalRemoteSegments = columnPhysicalAssetInlineReaderSlots + maxPooledProjectedReadCacheOverflowFiles + 4
		dummyPayload := []byte("remote-segment-bytes")
		for i := 0; i < totalRemoteSegments; i++ {
			fid := uint32(10_000 + i)
			segPath := joinColumnAssetSegmentPath(remoteRC.segmentDir, fid)
			unreg := remotecolumn.Register(segPath, int64(len(dummyPayload)), bytes.NewReader(dummyPayload), nil)
			defer unreg()
			r, err := remoteRC.fileForRef(ColumnAssetRef{
				Kind:       ColumnAssetKindTCS1TypedColumnPart,
				Namespace:  remoteRC.namespace,
				Generation: 1,
				PartID:     uint64(i + 1),
				FileID:     fid,
				Offset:     0,
				Length:     int64(len(dummyPayload)),
			})
			if err != nil || r == nil || r.remoteLease == nil {
				t.Fatalf("remote fileForRef(%d): r=%v err=%v", i, r, err)
			}
		}
		if remoteRC.fileOpens != 0 {
			t.Fatalf("expected remote readers to leave fileOpens=0, got %d", remoteRC.fileOpens)
		}
		wantOverflow := totalRemoteSegments - columnPhysicalAssetInlineReaderSlots
		if len(remoteRC.files) != wantOverflow || remoteRC.filesPeakLen != wantOverflow {
			t.Fatalf("pre-close remote overflow len=%d peak=%d want %d", len(remoteRC.files), remoteRC.filesPeakLen, wantOverflow)
		}
		if err := remoteRC.close(); err != nil {
			t.Fatalf("remoteRC.close: %v", err)
		}
		if len(remoteRC.files) != 0 || remoteRC.filesPeakLen != wantOverflow {
			t.Fatalf("post-close remote overflow len=%d peak=%d want 0 and %d", len(remoteRC.files), remoteRC.filesPeakLen, wantOverflow)
		}
		retainedLarge := retainProjectedWorkerReadCache(&remoteRC)
		if retainedLarge.files != nil || retainedLarge.filesPeakLen != 0 {
			t.Fatalf("expected oversized remote overflow map (peak=%d) to be dropped, got files=%v peak=%d", wantOverflow, retainedLarge.files != nil, retainedLarge.filesPeakLen)
		}
	})

	// Regression test for value-copying a populated columnPhysicalAssetReadCache
	// (e.g., prepareColumnPhysicalQueryInView transferring readCache by value into
	// ColumnPhysicalQueryRunner): reader pointer identity must remain intact on the
	// copy and closing the copy must close each *os.File / mmap poolLease once with nil error.
	t.Run("ValueCopiedPopulatedReadCachePreservesIdentityAndClosesCleanly", func(t *testing.T) {
		for _, forceReadAt := range []bool{false, true} {
			origRC, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
			if err != nil {
				t.Fatalf("newColumnPhysicalAssetReadCacheForView(forceReadAt=%v): %v", forceReadAt, err)
			}
			origRC.returnViews = !forceReadAt
			origRC.forceReadAtFallback = forceReadAt
			origRC.mmapPool = isolatedPool

			for i := 0; i < 3; i++ {
				if _, err := origRC.fileForRef(view.TypedColumnPartRefs[i].Ref); err != nil {
					t.Fatalf("origRC.fileForRef(%d, forceReadAt=%v): %v", i, forceReadAt, err)
				}
			}
			// Copy populated readCache by value (mirrors ColumnPhysicalQueryRunner{readCache: readCache}).
			copiedRC := origRC
			if copiedRC.inlineFiles == nil || copiedRC.file != &copiedRC.inlineFiles[0].r {
				t.Fatalf("forceReadAt=%v: copiedRC.file %p != &copiedRC.inlineFiles[0].r %p", forceReadAt, copiedRC.file, &copiedRC.inlineFiles[0].r)
			}
			if err := copiedRC.close(); err != nil {
				t.Fatalf("forceReadAt=%v: copiedRC.close() returned unexpected double-close error: %v", forceReadAt, err)
			}
			if copiedRC.file != nil || copiedRC.fileCloses != 3 {
				t.Fatalf("forceReadAt=%v: after close file=%v fileCloses=%d want nil and 3", forceReadAt, copiedRC.file, copiedRC.fileCloses)
			}
		}

		// Also exercise end-to-end PrepareColumnPhysicalQuery -> Close() on the multi-segment collection.
		runner, err := col.PrepareColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "url",
		})
		if err != nil {
			t.Fatalf("PrepareColumnPhysicalQuery: %v", err)
		}
		if _, err := runner.Run(); err != nil {
			_ = runner.Close()
			t.Fatalf("runner.Run: %v", err)
		}
		if err := runner.Close(); err != nil {
			t.Fatalf("runner.Close: %v", err)
		}
	})

	// End-to-end 6-segment parity across Workers=1 (single worker touches all 6 segments)
	// and Workers=6, for both ZeroCopyGranules and PreFilterGranule.
	cache := newColumnBlockCache(64 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()
	resetAllColdColumnCachesForRoot(rootDir)

	runSum := func(workers int, preFilter bool) (int64, int64) {
		var rows, sum atomic.Int64
		opts := ColumnarBatchScanOptions{
			Workers:                       workers,
			ZeroCopyGranules:              true,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			AcceptDictCodesU32:            true,
		}
		if preFilter {
			opts.PreFilterColumns = []string{"counter_id"}
			opts.PreFilterGranule = func(_ int, pre *ProjectedColumnBatch) (bool, error) {
				for _, cid := range pre.Columns[0].Int64s {
					if cid == 15 {
						return true, nil
					}
				}
				return false, nil
			}
		}
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"counter_id", "amount", "url"}, opts, func(_ int, batch *ProjectedColumnBatch) error {
			cids := batch.Columns[0].Int64s
			amts := batch.Columns[1].Int64s
			var localRows, localSum int64
			for r := 0; r < batch.Rows; r++ {
				if cids[r] == 15 {
					localRows++
					localSum += amts[r]
				}
			}
			rows.Add(localRows)
			sum.Add(localSum)
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(workers=%d, preFilter=%v): %v", workers, preFilter, err)
		}
		return rows.Load(), sum.Load()
	}

	r1, s1 := runSum(1, false)
	r6, s6 := runSum(6, false)
	rp1, sp1 := runSum(1, true)
	rp6, sp6 := runSum(6, true)
	if r1 <= 0 || r1 != r6 || r1 != rp1 || r1 != rp6 || s1 != s6 || s1 != sp1 || s1 != sp6 {
		t.Fatalf("6-segment scan parity mismatch: zc1=(%d,%d) zc6=(%d,%d) pre1=(%d,%d) pre6=(%d,%d)",
			r1, s1, r6, s6, rp1, sp1, rp6, sp6)
	}
}

func TestProjectedWorkerState_BlockVerifierAndPayloadPrefetchReuseAndFailClosedCRC(t *testing.T) {
	// 1. Unit test: slice reuse, state clearing across tasks, and capacity caps on resetForPool().
	var bv columnPartBlockVerifyState
	fakeLC := &columnPartLayoutChecksums{
		ColumnPartLayoutContractFast: &typedcolumn.ColumnPartLayoutContractFast{
			Columns: map[string]typedcolumn.ColumnPartLayoutContractFastColumn{},
		},
	}
	fakeView := columnPhysicalAssetProjectedView{sectionScoped: true, raw: make([]byte, 64)}
	var fakeRC columnPhysicalAssetReadCache

	st1 := bv.init(&fakeRC, ColumnAssetRef{PartID: 1}, fakeView, typedcolumn.ColumnPartImage{}, nil, fakeLC, []string{"c1", "c2", "c3"}, []bool{false, true, false}, 8)
	if st1 != &bv {
		t.Fatalf("expected bv.init to return &bv")
	}
	if bv.physNames[0] != "c1" || bv.physNames[1] != "" || bv.physNames[2] != "c3" {
		t.Fatalf("unexpected physNames: %v", bv.physNames)
	}
	if bv.wholeVerified[0] || !bv.wholeVerified[1] || bv.wholeVerified[2] {
		t.Fatalf("unexpected wholeVerified: %v", bv.wholeVerified)
	}
	// Simulate block 3 verified on task 1, then re-init for task 2 -> must clear!
	bv.blockVerified[0*8+3] = true
	bv.verifiedBytes[0] = 1234
	bv.wholeVerified[0] = true

	cols2 := []string{"a1", "a2"}
	reinitAllocs := testing.AllocsPerRun(50, func() {
		st2 := bv.init(&fakeRC, ColumnAssetRef{PartID: 2}, fakeView, typedcolumn.ColumnPartImage{}, nil, fakeLC, cols2, nil, 4)
		if st2 != &bv {
			t.Fatalf("expected &bv")
		}
	})
	if reinitAllocs != 0 {
		t.Fatalf("bv.init reuse allocs=%v want 0", reinitAllocs)
	}
	for i, v := range bv.blockVerified {
		if v {
			t.Fatalf("stale blockVerified[%d]=true leaked across bv.init", i)
		}
	}
	for i, v := range bv.wholeVerified {
		if v {
			t.Fatalf("stale wholeVerified[%d]=true leaked across bv.init", i)
		}
	}
	for i, b := range bv.verifiedBytes {
		if b != 0 {
			t.Fatalf("stale verifiedBytes[%d]=%d leaked across bv.init", i, b)
		}
	}

	// Oversized cap must be dropped on resetForPool(), normal cap retained, and all pointers scrubbed.
	bv.blockVerified = make([]bool, maxPooledColumnPartVerifyBlocks+10)
	bv.resetForPool()
	if bv.blockVerified != nil {
		t.Fatalf("expected oversized blockVerified to be released on resetForPool()")
	}
	if bv.rc != nil || bv.lc != nil || bv.pview.raw != nil || bv.colNames != nil {
		t.Fatalf("expected pointers scrubbed on bv.resetForPool()")
	}

	var pf projectedPayloadAdaptivePrefetcher
	fakeReader := &columnPhysicalAssetSegmentReader{mmap: make([]byte, 4096)}
	fakeMappedView := columnPhysicalAssetProjectedView{sectionScoped: true, reader: fakeReader, raw: fakeReader.mmap}
	fakeBlocks := make([]typedcolumn.ColumnBlock, 8)
	pfCols := []string{"p1", "p2"}
	p1 := pf.init(&fakeRC, ColumnAssetRef{PartID: 1}, fakeMappedView, typedcolumn.ColumnPartImage{}, nil, fakeLC, pfCols, nil, nil, 0, 8, fakeBlocks, 1<<20, nil, true, true)
	if p1 != &pf {
		t.Fatalf("expected pf.init to return &pf")
	}
	pf.advisedBytes = 8192
	pf.dlenAdvised = true
	pf.wholeColAdvised[0] = true
	pf.consecutiveMisses = 5
	pfAllocs := testing.AllocsPerRun(50, func() {
		p2 := pf.init(&fakeRC, ColumnAssetRef{PartID: 2}, fakeMappedView, typedcolumn.ColumnPartImage{}, nil, fakeLC, pfCols, nil, nil, 2, 6, fakeBlocks, 1<<20, nil, true, false)
		if p2 != &pf {
			t.Fatalf("expected &pf")
		}
	})
	if pfAllocs != 0 {
		t.Fatalf("pf.init reuse allocs=%v want 0", pfAllocs)
	}
	if pf.advisedBytes != 0 || pf.dlenAdvised || pf.wholeColAdvised[0] || pf.consecutiveMisses != 0 || pf.cursorBlock != 2 {
		t.Fatalf("stale state leaked across pf.init: %+v", pf)
	}
	pf.physNames = make([]string, maxPooledColumnPartVerifyCols+5)
	pf.resetForPool()
	if pf.physNames != nil || pf.pview.reader != nil || pf.pview.raw != nil || pf.lc != nil {
		t.Fatalf("expected oversized physNames dropped and mmap/reader pointers scrubbed on pf.resetForPool()")
	}

	// 2. End-to-end multi-part fail-closed block-CRC test on Workers=1:
	// Part 0 Block 5 is clean (verified first by worker 0's reused ws.blockVerifier),
	// Part 1 Block 5 is corrupted on disk! Worker 0 MUST NOT leak blockVerified[5]=true
	// from Part 0 to Part 1 and MUST fail closed with payload_crc32!
	if !i2MmapPoolPlatformSupportsMmap() {
		return
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "grp_id", Path: "grp_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_a", Path: "payload_a", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_s", Path: "payload_s", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_reuse_block_crc", cols, []ColumnSortKey{{Column: "grp_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	const (
		numGranules    = 16
		rowsPerGranule = 8192
		totalRows      = numGranules * rowsPerGranule
		targetBlock    = 5
	)
	for partIdx := 0; partIdx < 2; partIdx++ {
		ids := make([][]byte, totalRows)
		docs := make([][]byte, totalRows)
		for g := 0; g < numGranules; g++ {
			for r := 0; r < rowsPerGranule; r++ {
				idx := g*rowsPerGranule + r
				x := (uint64(idx+1+partIdx*99991) * 0x9e3779b97f4a7c15) ^ (uint64(g+17) * 0xbf58476d1ce4e5b9)
				ids[idx] = []byte(fmt.Sprintf("p%d-r%06d", partIdx, idx))
				docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"payload_a":%d,"payload_s":"val-%02d"}`, g, int64(x^(x>>31)), r%32))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", partIdx, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	ref1, _, lc1 := inspectPartLayoutChecksumsAt(t, col, d, 1)
	br1, ok := lc1.ColumnBlockRange("payload_a", targetBlock)
	if !ok || br1.Length == 0 {
		t.Fatalf("missing part 1 payload_a block %d range", targetBlock)
	}
	restoreCorrupt := flipSegmentByteAt(t, rootDir, ref1, int(br1.Offset)+int(br1.Length)/2)
	defer restoreCorrupt()

	cache := newColumnBlockCache(64 << 20)
	restoreCache := setGlobalColumnBlockCacheForTest(cache)
	defer restoreCache()
	resetAllColdColumnCachesForRoot(rootDir)

	_, err := col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "payload_s"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"grp_id"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			return len(batch.Columns[0].Int64s) > 0 && batch.Columns[0].Int64s[0] == targetBlock, nil
		},
	}, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "payload_crc32") {
		t.Fatalf("expected reused worker blockVerifier to fail closed on part 1 corrupt block 5, got err=%v", err)
	}
}

func TestScanProjectedColumnsParallel_105ColConcurrentRaceAndParity(t *testing.T) {
	const (
		numParts    = 5 // 5 segments (>4 inline slots)
		granulesPer = 6 // >=4 granules so intra-part splitting activates
		rowsPerPart = granulesPer * 8192
	)
	col, _, cleanup := open105ColMultiSegmentTestCollection(t, "race_105col", numParts, rowsPerPart)
	defer cleanup()

	cache := newColumnBlockCache(128 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	ctx := context.Background()
	projCols := []string{"day", "counter_id", "amount", "url", "referer", "title"}

	// Reference single-worker non-PREWHERE sum.
	var wantRows, wantSum int64
	_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
		Workers: 1,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		cids := batch.Columns[1].Int64s
		amts := batch.Columns[2].Int64s
		for r := 0; r < batch.Rows; r++ {
			if cids[r] >= 20 && cids[r] < 25 {
				wantRows++
				wantSum += amts[r]
			}
		}
		return nil
	})
	if err != nil || wantRows == 0 {
		t.Fatalf("reference scan: rows=%d err=%v", wantRows, err)
	}

	const goroutines = 12
	const loops = 4
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*loops)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < loops; iter++ {
				var gotRows, gotSum atomic.Int64
				opts := ColumnarBatchScanOptions{
					Workers:                       8, // intra-part split across 5 segments
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					AcceptDictCodesU32:            true,
				}
				if (gid+iter)%2 == 0 {
					opts.PreFilterColumns = []string{"counter_id"}
					opts.PreFilterGranule = func(_ int, pre *ProjectedColumnBatch) (bool, error) {
						for _, cid := range pre.Columns[0].Int64s {
							if cid >= 20 && cid < 25 {
								return true, nil
							}
						}
						return false, nil
					}
				}
				if (gid+iter)%3 == 0 {
					opts.DictRequirements = map[string]ProjectedDictRequirement{
						"title": ProjectedDictEmptyOnly,
					}
				}
				_, sErr := col.ScanProjectedColumnsParallel(ctx, projCols, opts, func(_ int, batch *ProjectedColumnBatch) error {
					cids := batch.Columns[1].Int64s
					amts := batch.Columns[2].Int64s
					var lr, ls int64
					for r := 0; r < batch.Rows; r++ {
						if cids[r] >= 20 && cids[r] < 25 {
							lr++
							ls += amts[r]
						}
					}
					gotRows.Add(lr)
					gotSum.Add(ls)
					return nil
				})
				if sErr != nil {
					errCh <- sErr
					return
				}
				if gotRows.Load() != wantRows || gotSum.Load() != wantSum {
					errCh <- fmt.Errorf("gid=%d iter=%d got=(%d,%d) want=(%d,%d)", gid, iter, gotRows.Load(), gotSum.Load(), wantRows, wantSum)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func BenchmarkScanProjectedColumnsParallel_105ColIntraPart_Alloc_AB(b *testing.B) {
	const (
		numParts    = 4
		granulesPer = 32
		rowsPerPart = granulesPer * 8192 // 1,048,576 rows across 4 distinct .tca segment files (128 granules -> 64 intra-part sub-tasks @ 32w)
	)
	col, _, cleanup := open105ColMultiSegmentTestCollection(b, "bench_105col_intrapart", numParts, rowsPerPart)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(256 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	ctx := context.Background()
	projCols := []string{"day", "counter_id", "amount", "url", "referer", "title"}

	// Warm caches and worker pools once outside timing.
	warmOpts := ColumnarBatchScanOptions{
		Workers:                       32,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
		PreFilterColumns:              []string{"day", "counter_id"},
		PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
			return pre.Rows > 0, nil
		},
	}
	if _, err := col.ScanProjectedColumnsParallel(ctx, projCols, warmOpts, func(_ int, _ *ProjectedColumnBatch) error {
		return nil
	}); err != nil {
		b.Fatalf("warmup PreFilterGranule: %v", err)
	}

	b.Run("PreFilterGranule_32w_64Tasks_4Segments", func(b *testing.B) {
		var sink atomic.Int64
		opts := ColumnarBatchScanOptions{
			Workers:                       32,
			ZeroCopyGranules:              true,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			AcceptDictCodesU32:            true,
			PreFilterColumns:              []string{"day", "counter_id"},
			PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
				// Selective granule filter: match 2 granules per part (8 of 128 granules)
				// so adaptive payload prefetcher + per-block CRC verifier activate per task.
				if len(pre.Columns[0].Int64s) == 0 {
					return false, nil
				}
				g := (pre.Columns[0].Int64s[0] - (int64(1) << 33)) % 100
				return g == 3 || g == 19, nil
			},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum atomic.Int64
			st, err := col.ScanProjectedColumnsParallel(ctx, projCols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				amts := batch.Columns[2].Int64s
				codes := batch.Columns[3].DictCodesU32
				var acc int64
				for r := 0; r < batch.Rows; r += 64 {
					acc += amts[r] + int64(codes[r])
				}
				sum.Add(acc)
				return nil
			})
			if err != nil {
				b.Fatalf("scan: %v", err)
			}
			if st.PreFilterGranulesPruned == 0 {
				b.Fatalf("expected zero-copy PreFilterGranule pruning to activate, got stats=%+v", st)
			}
			sink.Store(sum.Load())
		}
	})

	b.Run("ZeroCopyGranules_32w_64Tasks_4Segments", func(b *testing.B) {
		var sink atomic.Int64
		opts := ColumnarBatchScanOptions{
			Workers:                       32,
			ZeroCopyGranules:              true,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			AcceptDictCodesU32:            true,
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var sum atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, projCols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				amts := batch.Columns[2].Int64s
				var acc int64
				for r := 0; r < batch.Rows; r += 64 {
					acc += amts[r]
				}
				sum.Add(acc)
				return nil
			})
			if err != nil {
				b.Fatalf("scan: %v", err)
			}
			sink.Store(sum.Load())
		}
	})
}
