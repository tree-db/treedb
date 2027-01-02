package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

type cb1b2Fixture struct {
	mgr    *collections.CollectionManager
	rowCol *collections.Collection
	colCol *collections.Collection
	close  func()
}

func cb1b2OpenFixture(t *testing.T, parts, rowsPerPart int) *cb1b2Fixture {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "cb1b2_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		cleanup()
		t.Fatalf("create cb1b2_row: %v", err)
	}
	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "ip", "path": "ip", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ts", "path": "ts", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "uid", "path": "uid", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "a", "path": "a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "b", "path": "b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "val", "path": "val", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "fval", "path": "fval", "value_type": "double", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "ref", "path": "ref", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "ua", "path": "ua", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		cleanup()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "cb1b2_col",
		Options: colOpts,
	}); err != nil {
		cleanup()
		t.Fatalf("create cb1b2_col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("cb1b2_row")
	colCol, _ := mgr.OpenCollection("cb1b2_col")

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-%06d", p, i))
			grp := fmt.Sprintf("g%02d", gid%12)
			ip := int64(1000 + (gid % 650))
			ts := int64(1700000000 + (gid%900)*60 + (gid % 59))
			uid := int64(10000 + (gid % 1100))
			a := int64(gid % 24)
			b := int64((gid * 7) % 24)
			flag := int64(gid % 3)
			val := int64((gid % 100) + 1)
			fval := float64(val) + 0.25
			url := fmt.Sprintf("https://example.test/p/%d/item/%d?q=val", gid%5, gid%1200)
			ref := fmt.Sprintf("https://ref.test/src/%d/page/%d", gid%7, gid%900)
			ua := fmt.Sprintf("agent-%04d", gid%800)
			if gid%11 == 0 {
				docs[i] = []byte(fmt.Sprintf(
					`{"grp":%q,"ip":%d,"ts":%d,"uid":%d,"a":%d,"b":%d,"flag":%d,"val":%d,"fval":%.2f,"url":null,"ref":%q,"ua":%q}`,
					grp, ip, ts, uid, a, b, flag, val, fval, ref, ua,
				))
				continue
			}
			docs[i] = []byte(fmt.Sprintf(
				`{"grp":%q,"ip":%d,"ts":%d,"uid":%d,"a":%d,"b":%d,"flag":%d,"val":%d,"fval":%.2f,"url":%q,"ref":%q,"ua":%q}`,
				grp, ip, ts, uid, a, b, flag, val, fval, url, ref, ua,
			))
		}
		for _, col := range []*collections.Collection{rowCol, colCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cleanup()
				t.Fatalf("insert batch: %v", err)
			}
			if err := col.Flush(); err != nil {
				cleanup()
				t.Fatalf("flush: %v", err)
			}
		}
	}
	return &cb1b2Fixture{mgr: mgr, rowCol: rowCol, colCol: colCol, close: cleanup}
}

func cb1b2SortRows(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = cb1b2FormatRow(r)
	}
	sort.Strings(out)
	return out
}

func cb1b2FormatRow(r Row) string {
	vals := make([]any, len(r.Values))
	for i, v := range r.Values {
		switch v.Kind {
		case KindNull, KindMissing:
			vals[i] = nil
		case KindBool:
			vals[i] = v.Bool
		case KindInt64, KindDateTime:
			vals[i] = v.I64
		case KindUint64:
			vals[i] = v.U64
		case KindFloat64:
			if math.IsNaN(v.F64) {
				vals[i] = "NaN"
			} else {
				vals[i] = fmt.Sprintf("%.9g", v.F64)
			}
		case KindString:
			vals[i] = string(v.Bytes)
		case KindBytes:
			vals[i] = fmt.Sprintf("bytes:%x", v.Bytes)
		default:
			vals[i] = fmt.Sprintf("%s:%v", v.Kind, v)
		}
	}
	b, _ := json.Marshal(vals)
	return string(b)
}

func cb1b2AssertParity(t *testing.T, name string, got, want []Row, ordered bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got=%d want=%d", name, len(got), len(want))
	}
	var gotStrs, wantStrs []string
	if ordered {
		gotStrs = make([]string, len(got))
		wantStrs = make([]string, len(want))
		for i := range got {
			gotStrs[i] = cb1b2FormatRow(got[i])
			wantStrs[i] = cb1b2FormatRow(want[i])
		}
	} else {
		gotStrs = cb1b2SortRows(got)
		wantStrs = cb1b2SortRows(want)
	}
	if !reflect.DeepEqual(gotStrs, wantStrs) {
		limit := min(len(gotStrs), 5)
		t.Fatalf("%s: result mismatch:\n got[:%d]=%v\nwant[:%d]=%v", name, limit, gotStrs[:limit], limit, wantStrs[:limit])
	}
}

func cb1b2AssertDirGone(t *testing.T, dir string) {
	t.Helper()
	if dir == "" {
		return
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("expected spill dir %q to be removed, stat err=%v", dir, err)
	}
}

func TestArenaGroupTable_DistinctExtraMemoryChargedAndSpillRoundTrip(t *testing.T) {
	t.Run("distinct_and_push_and_sumbig_accounting", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggCountDistinct}, // 0
			{op: AggPush},          // 1
			{op: AggAddToSet},      // 2
			{op: AggSum},           // 3 (overflow -> sumBig)
		}
		var shared atomic.Int64
		ba := NewByteArena(0)
		va := NewValueArena(0)
		tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, ba, va, 0, &shared)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer func() {
			tbl.releaseMemory()
			ba.Release()
			va.Release()
		}()

		idx, err := tbl.findOrCreateGroup([]Value{StringValue("g1")})
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		base := tbl.extraBytes

		inputs := []Value{
			Int64Value(42),
			Float64Value(3.5),
			StringValue("alpha-distinct-payload"),
			BytesValue([]byte{1, 2, 3, 4, 5}),
		}
		for _, v := range inputs {
			if err := tbl.updateAggState(&tbl.aggs[idx*4+0], v); err != nil {
				t.Fatalf("cd update: %v", err)
			}
			if err := tbl.updateAggState(&tbl.aggs[idx*4+2], v); err != nil {
				t.Fatalf("addToSet update: %v", err)
			}
		}
		// Push enough elements to force slice doubling and verify cap tracking.
		for i := 0; i < 10; i++ {
			if err := tbl.updateAggState(&tbl.aggs[idx*4+1], StringValue(fmt.Sprintf("push-%02d", i))); err != nil {
				t.Fatalf("push update: %v", err)
			}
		}
		// Trigger int64 overflow into sumBig.
		if err := tbl.updateAggState(&tbl.aggs[idx*4+3], Int64Value(math.MaxInt64)); err != nil {
			t.Fatalf("sum max: %v", err)
		}
		if err := tbl.updateAggState(&tbl.aggs[idx*4+3], Int64Value(55)); err != nil {
			t.Fatalf("sum overflow: %v", err)
		}
		if err := tbl.commitMemory(); err != nil {
			t.Fatalf("commitMemory: %v", err)
		}

		delta := tbl.extraBytes - base
		wantMin := 2*(distinctElemHashInitBytes+4*distinctElemHashEntryBytes) + cb1b2AggBigIntBytes + int64(cap(tbl.aggExtras[tbl.aggs[idx*4+1].extraIdx].elems))*valueElemSize
		if delta < wantMin {
			t.Fatalf("extraBytes delta=%d < wantMin=%d", delta, wantMin)
		}
		if shared.Load() < tbl.memoryUsed() {
			t.Fatalf("sharedMem=%d < memoryUsed=%d", shared.Load(), tbl.memoryUsed())
		}

		tbl.cb1b2ResetForSpill(true)
		if got, want := shared.Load(), tbl.memoryUsed(); got != want {
			t.Fatalf("after cb1b2ResetForSpill(true) sharedMem=%d want=%d", got, want)
		}
		if len(tbl.entries) != 0 || len(tbl.aggs) != 0 || len(tbl.aggExtras) != 0 {
			t.Fatalf("expected emptied table after cb1b2ResetForSpill(true)")
		}
	})

	t.Run("chunked_binary_spill_round_trip", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggCountStar},     // 0
			{op: AggCount},         // 1
			{op: AggSum},           // 2 (sumBig)
			{op: AggAvg},           // 3
			{op: AggMin},           // 4
			{op: AggMax},           // 5
			{op: AggFirst},         // 6
			{op: AggLast},          // 7
			{op: AggCountDistinct}, // 8
			{op: AggAddToSet},      // 9
			{op: AggPush},          // 10
		}
		srcBA, srcVA := NewByteArena(0), NewValueArena(0)
		src, err := newArenaGroupTable(2, specs, NullSemanticsSQL, srcBA, srcVA, 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable src: %v", err)
		}
		src.exactIntSumString = true
		defer func() {
			src.releaseMemory()
			srcBA.Release()
			srcVA.Release()
		}()

		gIdx, err := src.findOrCreateGroup([]Value{StringValue("k1"), MicroTimestampValue(1700000123456789)})
		if err != nil {
			t.Fatalf("group: %v", err)
		}
		aggs := src.aggs[gIdx*len(specs) : (gIdx+1)*len(specs)]
		for i := 0; i < 40; i++ {
			aggs[0].count++
			_ = src.updateAggState(&aggs[1], Int64Value(int64(i)))
			if i == 0 {
				_ = src.updateAggState(&aggs[2], Int64Value(math.MaxInt64))
			} else if i == 1 {
				_ = src.updateAggState(&aggs[2], Int64Value(12345))
			}
			_ = src.updateAggState(&aggs[3], Float64Value(float64(i)+0.5))
			sv := StringValue(fmt.Sprintf("item-%03d-padding-payload", i%25))
			_ = src.updateAggState(&aggs[4], sv)
			_ = src.updateAggState(&aggs[5], sv)
			_ = src.updateAggState(&aggs[6], sv)
			_ = src.updateAggState(&aggs[7], sv)
			_ = src.updateAggState(&aggs[8], sv)
			_ = src.updateAggState(&aggs[9], Int64Value(int64(i%10)))
			_ = src.updateAggState(&aggs[10], BytesValue([]byte(fmt.Sprintf("b%02d", i))))
		}

		// Split across multiple continuation records by setting a tiny maxChunkBytes.
		var records [][]byte
		var scratch []byte
		if err := src.cb1b2SpillEntry(gIdx, 96, &scratch, func(_ uint64, rec []byte) error {
			records = append(records, append([]byte(nil), rec...))
			return nil
		}); err != nil {
			t.Fatalf("cb1b2SpillEntry: %v", err)
		}
		if len(records) < 3 {
			t.Fatalf("expected chunked continuation records (>=3), got %d", len(records))
		}

		dstBA, dstVA := NewByteArena(0), NewValueArena(0)
		tmpBA, tmpVA := NewByteArena(0), NewValueArena(0)
		dst, err := newArenaGroupTable(2, specs, NullSemanticsSQL, dstBA, dstVA, 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable dst: %v", err)
		}
		dst.exactIntSumString = true
		defer func() {
			dst.releaseMemory()
			dstBA.Release()
			dstVA.Release()
			tmpBA.Release()
			tmpVA.Release()
		}()
		for _, rec := range records {
			tmpBA.Reset()
			tmpVA.Reset()
			if err := dst.cb1b2MergeSpillRecord(rec, true, false, tmpBA, tmpVA, nil); err != nil {
				t.Fatalf("cb1b2MergeSpillRecord: %v", err)
			}
		}

		wantRows := src.Finalize()
		gotRows := dst.Finalize()
		if !reflect.DeepEqual(gotRows, wantRows) {
			t.Fatalf("round-trip mismatch:\n got=%v\nwant=%v", gotRows, wantRows)
		}
		if gotRows[0][1].tsUnit != 1 {
			t.Fatalf("expected tsUnit=1 preserved, got %d", gotRows[0][1].tsUnit)
		}

		// Verify edge-case scalar bit patterns round-trip exactly (NaN, -0.0, +0.0,
		// empty string, MinInt64, MaxInt64, MaxUint64).
		edgeVals := []Value{
			Float64Value(math.NaN()),
			Float64Value(math.Copysign(0, -1)),
			Float64Value(0.0),
			StringValue(""),
			Int64Value(math.MinInt64),
			Int64Value(math.MaxInt64),
			Uint64Value(math.MaxUint64),
		}
		edgeBA, edgeVA := NewByteArena(0), NewValueArena(0)
		defer func() {
			edgeBA.Release()
			edgeVA.Release()
		}()
		for i, want := range edgeVals {
			enc, err := cb1b2AppendValue(nil, want, 0)
			if err != nil {
				t.Fatalf("edge[%d] encode: %v", i, err)
			}
			got, n, err := cb1b2DecodeValue(enc, edgeBA, edgeVA, 0)
			if err != nil || n != len(enc) {
				t.Fatalf("edge[%d] decode: err=%v n=%d len=%d", i, err, n, len(enc))
			}
			if got.Kind != want.Kind {
				t.Fatalf("edge[%d] kind mismatch: got=%v want=%v", i, got.Kind, want.Kind)
			}
			switch want.Kind {
			case KindFloat64:
				if math.IsNaN(want.F64) {
					if !math.IsNaN(got.F64) {
						t.Fatalf("edge[%d] expected NaN, got %v", i, got.F64)
					}
				} else if math.Float64bits(got.F64) != math.Float64bits(want.F64) {
					t.Fatalf("edge[%d] float bits mismatch: got=%x want=%x", i, math.Float64bits(got.F64), math.Float64bits(want.F64))
				}
			case KindString:
				if len(got.Bytes) != 0 {
					t.Fatalf("edge[%d] expected empty string, got %q", i, string(got.Bytes))
				}
			case KindInt64:
				if got.I64 != want.I64 {
					t.Fatalf("edge[%d] int64 mismatch: got=%d want=%d", i, got.I64, want.I64)
				}
			case KindUint64:
				if got.U64 != want.U64 {
					t.Fatalf("edge[%d] uint64 mismatch: got=%d want=%d", i, got.U64, want.U64)
				}
			}
		}
	})

	t.Run("atomic_row_update_rollback_no_double_count", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggCountStar},
			{op: AggCountDistinct, fastKind: aggFastField, fastSlot: 1},
			{op: AggCountDistinct, fastKind: aggFastField, fastSlot: 2},
		}
		var shared atomic.Int64
		ba, va, rowArena := NewByteArena(0), NewValueArena(0), NewByteArena(0)
		tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, ba, va, 1<<20, &shared)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer func() {
			tbl.releaseMemory()
			ba.Release()
			va.Release()
			rowArena.Release()
		}()
		keyExprs := []compiledNamedExpr{{fastSlot: 0}}
		keyScr := make([]Value, 1)
		var rb cb1b2RowRollbackScratch

		row1 := []Value{StringValue("g"), StringValue("a1"), StringValue("b1")}
		if err := tbl.cb1b2UpdateRowAtomic(row1, RowMeta{}, keyExprs, keyScr, rowArena, &rb); err != nil {
			t.Fatalf("row1: %v", err)
		}
		// Force OOM mid-row on the 2nd distinct agg by giving just enough budget for 1 distinct entry.
		tbl.maxMemBytes = tbl.memoryUsed() + distinctElemHashEntryBytes + valueElemSize + 16
		row2 := []Value{StringValue("g"), StringValue("a2"), StringValue("b2")}
		if err := tbl.cb1b2UpdateRowAtomic(row2, RowMeta{}, keyExprs, keyScr, rowArena, &rb); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on row2, got %v", err)
		}
		// COUNT(*) and first COUNT(DISTINCT) must both have been rolled back to 1.
		if tbl.aggs[0].count != 1 || tbl.aggs[1].count != 1 || tbl.aggs[2].count != 1 {
			t.Fatalf("rollback failed, counts=%d,%d,%d want 1,1,1", tbl.aggs[0].count, tbl.aggs[1].count, tbl.aggs[2].count)
		}
		// Relax budget and retry row2: counts must become exact 2,2,2.
		tbl.maxMemBytes = 1 << 20
		if err := tbl.cb1b2UpdateRowAtomic(row2, RowMeta{}, keyExprs, keyScr, rowArena, &rb); err != nil {
			t.Fatalf("retry row2: %v", err)
		}
		if tbl.aggs[0].count != 2 || tbl.aggs[1].count != 2 || tbl.aggs[2].count != 2 {
			t.Fatalf("after retry counts=%d,%d,%d want 2,2,2", tbl.aggs[0].count, tbl.aggs[1].count, tbl.aggs[2].count)
		}
	})

	t.Run("short_push_before_large_distinct_no_continuation_dup", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggPush},          // 0: short, completes in record 0
			{op: AggCountDistinct}, // 1: large, forces continuation records
		}
		srcBA, srcVA := NewByteArena(0), NewValueArena(0)
		src, err := newArenaGroupTable(1, specs, NullSemanticsSQL, srcBA, srcVA, 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable src: %v", err)
		}
		defer func() {
			src.releaseMemory()
			srcBA.Release()
			srcVA.Release()
		}()

		gIdx, err := src.findOrCreateGroup([]Value{StringValue("g-cont")})
		if err != nil {
			t.Fatalf("group: %v", err)
		}
		aggs := src.aggs[gIdx*2 : (gIdx+1)*2]
		wantPush := []Value{StringValue("p1"), StringValue("p2"), StringValue("p3")}
		for _, v := range wantPush {
			if err := src.updateAggState(&aggs[0], v); err != nil {
				t.Fatalf("push update: %v", err)
			}
		}
		const distinctCount = 40
		for i := 0; i < distinctCount; i++ {
			if err := src.updateAggState(&aggs[1], StringValue(fmt.Sprintf("distinct-cont-%03d-payload", i))); err != nil {
				t.Fatalf("distinct update(%d): %v", i, err)
			}
		}

		var records [][]byte
		var scratch []byte
		if err := src.cb1b2SpillEntry(gIdx, 96, &scratch, func(_ uint64, rec []byte) error {
			records = append(records, append([]byte(nil), rec...))
			return nil
		}); err != nil {
			t.Fatalf("cb1b2SpillEntry: %v", err)
		}
		if len(records) < 3 {
			t.Fatalf("expected continuation records (>=3), got %d", len(records))
		}

		dstBA, dstVA := NewByteArena(0), NewValueArena(0)
		dst, err := newArenaGroupTable(1, specs, NullSemanticsSQL, dstBA, dstVA, 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable dst: %v", err)
		}
		defer func() {
			dst.releaseMemory()
			dstBA.Release()
			dstVA.Release()
		}()
		for _, rec := range records {
			if err := dst.cb1b2MergeSpillRecord(rec, true, false, nil, nil, nil); err != nil {
				t.Fatalf("cb1b2MergeSpillRecord: %v", err)
			}
		}

		gotRows := dst.Finalize()
		if len(gotRows) != 1 {
			t.Fatalf("got %d rows, want 1", len(gotRows))
		}
		gotPush := gotRows[0][1]
		if gotPush.Kind != KindArray || len(gotPush.Elems) != len(wantPush) {
			t.Fatalf("AggPush mismatch: got=%v want len=%d", gotPush, len(wantPush))
		}
		for i := range wantPush {
			if !reflect.DeepEqual(gotPush.Elems[i], wantPush[i]) {
				t.Fatalf("AggPush[%d] mismatch: got=%v want=%v", i, gotPush.Elems[i], wantPush[i])
			}
		}
		if gotRows[0][2].Kind != KindInt64 || gotRows[0][2].I64 != distinctCount {
			t.Fatalf("COUNT(DISTINCT) mismatch: got=%v want=%d", gotRows[0][2], distinctCount)
		}
	})
}

func TestColumnarGroupBySpill_MultiCountDistinctAndHighCardKeys(t *testing.T) {
	// Keep cb1b2GroupBySpiller's whitebox spill hooks & wantSpill assertions on
	// the disk-spilling group-by path rather than satisfying 512 KiB multi-distinct
	// cases entirely in memory via execColumnarRoaringCountDistinct.
	prevRoaring := roaringCountDistinctForceDisable.Swap(true)
	defer roaringCountDistinctForceDisable.Store(prevRoaring)

	fx := cb1b2OpenFixture(t, 4, 800)
	defer fx.close()

	ctx := context.Background()

	cases := []struct {
		name      string
		plan      QueryPlan
		budget    int64
		ordered   bool
		wantSpill bool
	}{
		{
			name: "q028_q095_multi_count_distinct_case_when",
			plan: QueryPlan{
				CollectionName: "cb1b2_col",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
						{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
						{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
						{
							Name: "d_cond",
							Op:   AggCountDistinct,
							Expr: Call("CASE", Eq(Field("flag"), Lit(Int64Value(1))), Field("ref"), Lit(NullValue())),
						},
					},
				},
			},
			budget:    512 << 10,
			wantSpill: true,
		},
		{
			name: "q086_expr_count_distinct",
			plan: QueryPlan{
				CollectionName: "cb1b2_col",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{
							Name: "d_mod",
							Op:   AggCountDistinct,
							Expr: Bin(OpMod, Bin(OpAdd, Bin(OpSub, Field("a"), Field("b")), Lit(Int64Value(24))), Lit(Int64Value(24))),
						},
						{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					},
				},
			},
			budget:    512 << 10,
			wantSpill: true,
		},
		{
			name: "q096_string_expr_key_distinct_url_avg",
			plan: QueryPlan{
				CollectionName: "cb1b2_col",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "url_len_bucket", Expr: Bin(OpMod, Call("LENGTH", Field("url")), Lit(Int64Value(7)))},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
						{Name: "avg_val", Op: AggAvg, Expr: Field("fval")},
						{Name: "min_val", Op: AggMin, Expr: Field("val")},
						{Name: "max_val", Op: AggMax, Expr: Field("val")},
					},
				},
			},
			budget:    512 << 10,
			wantSpill: true,
		},
		{
			name: "q010_q029_high_card_2key_having_topk",
			plan: QueryPlan{
				CollectionName: "cb1b2_col",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ip", Expr: Field("ip")},
						{Name: "minute_bucket", Expr: Bin(OpDiv, Field("ts"), Lit(Int64Value(60)))},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "d_uid", Op: AggCountDistinct, Expr: Field("uid")},
						{Name: "sum_val", Op: AggSum, Expr: Field("val")},
						{Name: "avg_val", Op: AggAvg, Expr: Field("fval")},
					},
				},
				Having: Gte(Field("cnt"), Lit(Int64Value(1))),
				OrderBy: []OrderBySpec{
					{Field: "cnt", Desc: true},
					{Field: "ip", Desc: false},
					{Field: "minute_bucket", Desc: false},
				},
				Limit:  30,
				Offset: 5,
			},
			budget:    512 << 10,
			ordered:   true,
			wantSpill: true,
		},
		{
			name: "global_multi_count_distinct_elem_split",
			plan: QueryPlan{
				CollectionName: "cb1b2_col",
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
						{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
						{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
					},
				},
			},
			budget:    256 << 10,
			wantSpill: true,
		},
	}

	for _, workers := range []int{2, 4} {
		for _, tc := range cases {
			name := fmt.Sprintf("%s/w=%d", tc.name, workers)
			t.Run(name, func(t *testing.T) {
				rowPlan := tc.plan
				rowPlan.CollectionName = "cb1b2_row"
				rowCP, err := Compile(fx.rowCol, fx.mgr, rowPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				wantRes, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}

				var (
					mu        sync.Mutex
					spillDirs []string
					telemetry cb1b2SpillTelemetry
				)
				prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
					onSpillDir: func(dir string) {
						mu.Lock()
						spillDirs = append(spillDirs, dir)
						mu.Unlock()
					},
					onComplete: func(s cb1b2SpillTelemetry) {
						mu.Lock()
						telemetry = s
						mu.Unlock()
					},
				})
				defer cb1b2SpillHooks.Store(prev)

				colCP, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        workers,
					MaxMemoryBytes: tc.budget,
				})
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				gotRes, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec col (budget=%d): %v", tc.budget, err)
				}
				cb1b2AssertParity(t, name, gotRes.Rows, wantRes.Rows, tc.ordered)

				mu.Lock()
				dirsCopy := append([]string(nil), spillDirs...)
				tel := telemetry
				mu.Unlock()
				for _, d := range dirsCopy {
					cb1b2AssertDirGone(t, d)
				}
				if tc.wantSpill && tel.spilledBytes == 0 {
					t.Fatalf("%s: expected disk spill activity under budget=%d, got telemetry=%+v", name, tc.budget, tel)
				}
			})
		}
	}

	t.Run("group_row_sink_streaming", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
					{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
				},
			},
		}
		rowPlan := plan
		rowPlan.CollectionName = "cb1b2_row"
		rowCP, err := Compile(fx.rowCol, fx.mgr, rowPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := rowCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		var sinkRows []Row
		var spilled atomic.Int64
		var spillDirs []string
		var mu sync.Mutex
		prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				spillDirs = append(spillDirs, dir)
				mu.Unlock()
			},
			onComplete: func(s cb1b2SpillTelemetry) {
				spilled.Store(s.spilledBytes)
			},
		})
		defer cb1b2SpillHooks.Store(prev)

		colCP, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 << 10,
			GroupRowSink: func(r Row) error {
				sinkRows = append(sinkRows, r)
				return nil
			},
		})
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		gotRes, err := colCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col sink: %v", err)
		}
		if spilled.Load() == 0 {
			t.Fatalf("expected spill activity for GroupRowSink test")
		}
		if len(gotRes.Rows) != 0 {
			t.Fatalf("expected empty QueryResult.Rows when GroupRowSink honored, got %d", len(gotRes.Rows))
		}
		cb1b2AssertParity(t, "group_row_sink_streaming", sinkRows, wantRes.Rows, false)
		mu.Lock()
		dirsCopy := append([]string(nil), spillDirs...)
		mu.Unlock()
		for _, d := range dirsCopy {
			cb1b2AssertDirGone(t, d)
		}
	})

	t.Run("mid_spill_context_cancel_cleans_temp_dirs", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var (
			mu        sync.Mutex
			spillDirs []string
		)
		prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				spillDirs = append(spillDirs, dir)
				mu.Unlock()
				cancel()
			},
		})
		defer cb1b2SpillHooks.Store(prev)

		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
					{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
				},
			},
		}
		colCP, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 << 10,
		})
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		_, err = colCP.Execute(cctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		mu.Lock()
		dirsCopy := append([]string(nil), spillDirs...)
		mu.Unlock()
		if len(dirsCopy) == 0 {
			t.Fatalf("expected OnSpillDir to fire before cancel")
		}
		for _, d := range dirsCopy {
			cb1b2AssertDirGone(t, d)
		}
	})

	t.Run("max_scan_docs_and_tiny_budget_fail_closed", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
				},
			},
		}
		cpScan, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 << 10,
			MaxScanDocs:    100,
		})
		if err != nil {
			t.Fatalf("compile scan limit: %v", err)
		}
		if _, err := cpScan.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}

		var dirCreated atomic.Bool
		prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
			onSpillDir: func(_ string) { dirCreated.Store(true) },
		})
		defer cb1b2SpillHooks.Store(prev)

		cpTiny, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 16 << 10,
		})
		if err != nil {
			t.Fatalf("compile tiny: %v", err)
		}
		if _, err := cpTiny.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded under 16 KiB budget, got %v", err)
		}
		if dirCreated.Load() {
			t.Fatalf("tiny budget (< 64 KiB) must not create spill dir")
		}
	})

	t.Run("composite_array_object_count_distinct_spill", func(t *testing.T) {
		specs := []compiledAggSpec{{op: AggCountDistinct}}
		var totalMem atomic.Int64
		const budget = int64(512 << 10)
		spiller := newCB1B2GroupBySpiller(1, budget, &totalMem)
		defer spiller.close()

		ba := NewByteArena(budget)
		va := cb1b2NewBoundedValueArena(budget)
		tbl, err := newArenaGroupTable(1, specs, NullSemanticsSQL, ba, va, budget, &totalMem)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer func() {
			tbl.releaseMemory()
			ba.Release()
			va.Release()
		}()

		const numItems = 250
		for i := 0; i < numItems; i++ {
			k := ArrayValue([]Value{StringValue("k"), Int64Value(int64(i % 2))})
			elem := ObjectValue([]Value{
				StringValue("id"), Int64Value(int64(i % 120)),
				StringValue("tag"), StringValue(fmt.Sprintf("tag-%04d-composite", i%120)),
			})
			idx, err := tbl.findOrCreateGroup([]Value{k})
			if err != nil {
				t.Fatalf("findOrCreateGroup(%d): %v", i, err)
			}
			if err := tbl.updateAggState(&tbl.aggs[idx], elem); err != nil {
				t.Fatalf("updateAggState(%d): %v", i, err)
			}
		}
		if err := spiller.flushTable(ctx, tbl, true); err != nil {
			t.Fatalf("flushTable: %v", err)
		}
		store := spiller.ensureStore()
		if err := store.DropWriterBuffers(); err != nil {
			t.Fatalf("DropWriterBuffers: %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		cp := &CompiledPlan{
			groupKeys: []compiledNamedExpr{{name: "k"}},
			groupAggs: specs,
			opts:      QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		var gotTotal int64
		emitter := newCB1B2SpillEmitter(cp, ctx, budget, &totalMem, &spiller.peakMem)
		defer emitter.release()
		for p := 0; p < spiller.numParts; p++ {
			if !store.HasSpilled(p) || store.PartitionRecCount(p) == 0 {
				store.ReleasePartition(p)
				continue
			}
			if _, err := spiller.reducePartitionDistinctSplit(ctx, cp, store, p, 0, emitter); err != nil {
				t.Fatalf("reducePartitionDistinctSplit(part=%d): %v", p, err)
			}
			store.ReleasePartition(p)
		}
		for _, tup := range emitter.allTuples {
			gotTotal += tup[1].I64
		}
		// 120 distinct composite objects across parity buckets (each even/odd id maps to one key).
		if gotTotal != 120 {
			t.Fatalf("composite distinct total=%d want=120 (groups=%d)", gotTotal, len(emitter.allTuples))
		}
	})

	t.Run("filtered_dict_lut_contention_under_tight_budget", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			Filter: And(
				Neq(Field("grp"), Lit(StringValue("g11"))),
				Or(
					Like(Field("ref"), "%page%"),
					Like(Field("ua"), "agent-0%"),
				),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
					{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
				},
			},
		}
		rowPlan := plan
		rowPlan.CollectionName = "cb1b2_row"
		rowCP, err := Compile(fx.rowCol, fx.mgr, rowPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := rowCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		var (
			mu        sync.Mutex
			spillDirs []string
		)
		prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				spillDirs = append(spillDirs, dir)
				mu.Unlock()
			},
		})
		defer cb1b2SpillHooks.Store(prev)

		colCP, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 512 << 10,
		})
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		gotRes, err := colCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col filtered tight budget: %v", err)
		}
		cb1b2AssertParity(t, "filtered_dict_lut_contention_under_tight_budget", gotRes.Rows, wantRes.Rows, false)
		mu.Lock()
		dirsCopy := append([]string(nil), spillDirs...)
		mu.Unlock()
		for _, d := range dirsCopy {
			cb1b2AssertDirGone(t, d)
		}
	})

	t.Run("dict_eval_and_multikey_oom_fallthrough_to_spill", func(t *testing.T) {
		plans := []struct {
			name string
			plan QueryPlan
		}{
			{
				name: "dict_eval_shape",
				plan: QueryPlan{
					CollectionName: "cb1b2_col",
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "ref", Expr: Field("ref")}},
						Aggs: []AggSpec{
							{Name: "cnt", Op: AggCountStar},
							{Name: "min_ref", Op: AggMin, Expr: Field("ref")},
						},
					},
				},
			},
			{
				name: "multikey_shape",
				plan: QueryPlan{
					CollectionName: "cb1b2_col",
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "ip", Expr: Field("ip")},
							{Name: "grp", Expr: Field("grp")},
							{Name: "flag", Expr: Field("flag")},
						},
						Aggs: []AggSpec{
							{Name: "cnt", Op: AggCountStar},
							{Name: "sum_val", Op: AggSum, Expr: Field("val")},
						},
					},
				},
			},
		}
		for _, tc := range plans {
			t.Run(tc.name, func(t *testing.T) {
				rowPlan := tc.plan
				rowPlan.CollectionName = "cb1b2_row"
				rowCP, err := Compile(fx.rowCol, fx.mgr, rowPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
				if err != nil {
					t.Fatalf("compile row: %v", err)
				}
				wantRes, err := rowCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec row: %v", err)
				}

				var sinkRows []Row
				colCP, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: 128 << 10,
					GroupRowSink: func(r Row) error {
						sinkRows = append(sinkRows, r)
						return nil
					},
				})
				if err != nil {
					t.Fatalf("compile col: %v", err)
				}
				gotRes, err := colCP.Execute(ctx)
				if err != nil {
					t.Fatalf("exec col (%s, 128KiB): %v", tc.name, err)
				}
				gotRows := gotRes.Rows
				if len(gotRows) == 0 && len(sinkRows) > 0 {
					gotRows = sinkRows
				}
				cb1b2AssertParity(t, tc.name, gotRows, wantRes.Rows, false)
			})
		}
	})

	t.Run("emit_oom_no_repartition_dup", func(t *testing.T) {
		var (
			sinkCalls atomic.Int64
			keySplits atomic.Int64
		)
		prev := cb1b2SpillHooks.Swap(&cb1b2SpillTestHooks{
			onComplete: func(s cb1b2SpillTelemetry) {
				keySplits.Store(s.recursiveKeySplits)
			},
		})
		defer cb1b2SpillHooks.Store(prev)

		// Force distinct-split emission by using global multi-COUNT(DISTINCT) under tight budget,
		// and return ErrMemoryLimitExceeded on the 1st emitted row from GroupRowSink.
		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
					{Name: "d_ref", Op: AggCountDistinct, Expr: Field("ref")},
					{Name: "d_ua", Op: AggCountDistinct, Expr: Field("ua")},
				},
			},
		}
		colCP, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 << 10,
			GroupRowSink: func(_ Row) error {
				if sinkCalls.Add(1) == 1 {
					return ErrMemoryLimitExceeded
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := colCP.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded from sink, got %v", err)
		}
		if got := sinkCalls.Load(); got != 1 {
			t.Fatalf("expected sink to be called exactly once (no repartition/dup on emit OOM), got %d", got)
		}
		if got := keySplits.Load(); got != 0 {
			t.Fatalf("expected 0 recursive key splits after emit OOM, got %d", got)
		}
	})

	t.Run("having_exists_first_missing_parity", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggFirst},
			{op: AggLast},
		}
		ba, va := NewByteArena(0), NewValueArena(0)
		tbl, err := newArenaGroupTable(1, specs, NullSemanticsMongo, ba, va, 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer func() {
			tbl.releaseMemory()
			ba.Release()
			va.Release()
		}()
		idx, err := tbl.findOrCreateGroup([]Value{StringValue("g")})
		if err != nil {
			t.Fatalf("group: %v", err)
		}
		if err := tbl.updateAggState(&tbl.aggs[idx*2+0], MissingValue()); err != nil {
			t.Fatalf("first missing: %v", err)
		}
		if err := tbl.updateAggState(&tbl.aggs[idx*2+1], MissingValue()); err != nil {
			t.Fatalf("last missing: %v", err)
		}
		tup := make([]Value, 3)
		tbl.fillEntryBorrowed(idx, tup)
		want := tbl.Finalize()[0]
		if tup[1].Kind != KindNull || want[1].Kind != KindNull {
			t.Fatalf("borrowed FIRST missing=%v want NullValue (materialized=%v)", tup[1].Kind, want[1].Kind)
		}
		if tup[2].Kind != KindNull || want[2].Kind != KindNull {
			t.Fatalf("borrowed LAST missing=%v want NullValue (materialized=%v)", tup[2].Kind, want[2].Kind)
		}
	})

	t.Run("unordered_limit_offset_bounded_output", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b2_col",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "ip", Expr: Field("ip")},
					{Name: "grp", Expr: Field("grp")},
					{Name: "flag", Expr: Field("flag")},
				},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "d_url", Op: AggCountDistinct, Expr: Field("url")},
				},
			},
			Having: Gte(Field("cnt"), Lit(Int64Value(1))),
			Limit:  1,
			Offset: 1,
		}
		colCP, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		gotRes, err := colCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec unordered limit 1 offset 1 under 128KiB: %v", err)
		}
		if len(gotRes.Rows) != 1 {
			t.Fatalf("got %d rows, want 1", len(gotRes.Rows))
		}
	})

	t.Run("single_large_group_key_exceeding_quarter_budget", func(t *testing.T) {
		const budget = int64(256 << 10)
		// Key length 80 KiB > budget/4 (64 KiB), yet well within 256 KiB total budget.
		bigKey := make([]byte, 80<<10)
		for i := range bigKey {
			bigKey[i] = 'k'
		}
		var totalMem atomic.Int64
		spiller := newCB1B2GroupBySpiller(1, budget, &totalMem)
		defer spiller.close()
		ba := NewByteArena(budget / 4)
		va := NewValueArena(budget / 8)
		tbl, err := newArenaGroupTable(1, []compiledAggSpec{{op: AggCountStar}}, NullSemanticsSQL, ba, va, budget, &totalMem)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer func() {
			tbl.releaseMemory()
			ba.Release()
			va.Release()
		}()
		keyExprs := []compiledNamedExpr{{fastSlot: 0}}
		keyScr := make([]Value, 1)
		rowArena := NewByteArena(budget)
		defer rowArena.Release()
		var rb cb1b2RowRollbackScratch
		row := []Value{StringValue(string(bigKey))}
		if err := tbl.cb1b2UpdateRowAtomic(row, RowMeta{}, keyExprs, keyScr, rowArena, &rb); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected initial soft cap rejection, got %v", err)
		}
		tbl.cb1b2ResetForSpill(true)
		tbl.byteArena.SetMaxBytes(budget)
		if err := tbl.cb1b2UpdateRowAtomic(row, RowMeta{}, keyExprs, keyScr, rowArena, &rb); err != nil {
			t.Fatalf("expected single 80KiB key to succeed after bumping soft cap to %d: %v", budget, err)
		}
		if len(tbl.entries) != 1 || len(tbl.entries[0].keys[0].Bytes) != len(bigKey) {
			t.Fatalf("unexpected group state for single large key")
		}
	})
}
