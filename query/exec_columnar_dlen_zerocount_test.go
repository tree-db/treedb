package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/typedcolumn"
)

type v4PartOnDisk struct {
	segPath string
	partOff int64
	partLen int
	img     typedcolumn.ColumnPartImage
	lc      typedcolumn.ColumnPartLayoutContract
	dlenSec typedcolumn.ColumnPartImageSection
	dlenIdx *typedcolumn.DictLengthsIndex
	hasDLEN bool
}

func (p v4PartOnDisk) columnContract(name string) (typedcolumn.ColumnPartLayoutContractColumn, bool) {
	for _, c := range p.lc.Columns {
		if c.Name == name {
			return c, true
		}
	}
	return typedcolumn.ColumnPartLayoutContractColumn{}, false
}

func inspectV4PartsOnDisk(t *testing.T, dbDir string) []v4PartOnDisk {
	t.Helper()
	magic := []byte{'T', 'C', 'I', 'M'}
	var parts []v4PartOnDisk
	err := filepath.WalkDir(dbDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".tca") {
			return err
		}
		data, rErr := os.ReadFile(path)
		if rErr != nil {
			return rErr
		}
		off := 0
		for off < len(data) {
			idx := bytes.Index(data[off:], magic)
			if idx < 0 {
				break
			}
			pos := off + idx
			img, pErr := typedcolumn.ParseColumnPartImage(data[pos:])
			if pErr != nil {
				off = pos + 4
				continue
			}
			partLen := img.ManifestBytes
			for _, sec := range img.Sections {
				if end := sec.Offset + sec.Length; end > partLen {
					partLen = end
				}
			}
			if partLen <= 0 || pos+partLen > len(data) {
				off = pos + 4
				continue
			}
			lcSec, lcErr := img.LayoutContractSection()
			if lcErr != nil {
				off = pos + 4
				continue
			}
			rawPart := data[pos : pos+partLen]
			lcPayload, dErr := typedcolumn.DecompressColumnPartLayoutContractSection(lcSec, rawPart[lcSec.Offset:lcSec.Offset+lcSec.Length])
			if dErr != nil {
				off = pos + 4
				continue
			}
			lc, fErr := typedcolumn.DecodeColumnPartLayoutContract(lcPayload)
			if fErr != nil {
				off = pos + 4
				continue
			}
			p := v4PartOnDisk{
				segPath: path,
				partOff: int64(pos),
				partLen: partLen,
				img:     img,
				lc:      lc,
			}
			if dlenSec, hasDLEN, sErr := img.DictLengthsSection(); sErr == nil && hasDLEN {
				dlenIdx, iErr := typedcolumn.ParseDictLengthsIndex(rawPart[dlenSec.Offset : dlenSec.Offset+dlenSec.Length])
				if iErr != nil {
					t.Fatalf("ParseDictLengthsIndex(%s): %v", path, iErr)
				}
				p.dlenSec = dlenSec
				p.dlenIdx = dlenIdx
				p.hasDLEN = true
			}
			parts = append(parts, p)
			off = pos + partLen
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", dbDir, err)
	}
	if len(parts) == 0 {
		t.Fatalf("no v4 typedcolumn parts found under %s", dbDir)
	}
	return parts
}

func flipFileByteAt(t *testing.T, path string, absOffset int64) func() {
	t.Helper()
	flip := func() {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", path, err)
		}
		var b [1]byte
		if _, err := f.ReadAt(b[:], absOffset); err != nil {
			_ = f.Close()
			t.Fatalf("ReadAt(%s, %d): %v", path, absOffset, err)
		}
		b[0] ^= 0xff
		if _, err := f.WriteAt(b[:], absOffset); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(%s, %d): %v", path, absOffset, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(%s): %v", path, err)
		}
	}
	flip()
	return flip
}

func assertRowsEqualStrict(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count got=%d want=%d\ngot=%+v\nwant=%+v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row[%d] col count got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for j := range want[i].Values {
			gv, wv := got[i].Values[j], want[i].Values[j]
			if gv.Kind != wv.Kind {
				t.Fatalf("%s: row[%d][%d] kind got=%v (%+v) want=%v (%+v)", label, i, j, gv.Kind, gv, wv.Kind, wv)
			}
			switch wv.Kind {
			case KindInt64:
				if gv.I64 != wv.I64 {
					t.Fatalf("%s: row[%d][%d] int64 got=%d want=%d", label, i, j, gv.I64, wv.I64)
				}
			case KindFloat64:
				if math.IsNaN(wv.F64) {
					if !math.IsNaN(gv.F64) {
						t.Fatalf("%s: row[%d][%d] float got=%v want NaN", label, i, j, gv.F64)
					}
				} else if math.Abs(gv.F64-wv.F64) > 1e-9*math.Max(1, math.Abs(wv.F64)) {
					t.Fatalf("%s: row[%d][%d] float got=%.15g want=%.15g", label, i, j, gv.F64, wv.F64)
				}
			case KindString:
				if gv.AsString() != wv.AsString() {
					t.Fatalf("%s: row[%d][%d] string got=%q want=%q", label, i, j, gv.AsString(), wv.AsString())
				}
			case KindNull, KindMissing:
			default:
				if gv.AsString() != wv.AsString() {
					t.Fatalf("%s: row[%d][%d] val got=%+v want=%+v", label, i, j, gv, wv)
				}
			}
		}
	}
}

func execPlanForTest(t *testing.T, col *collections.Collection, plan QueryPlan, opts QueryOptions) (*QueryResult, error) {
	t.Helper()
	cp, err := Compile(col, nil, plan, opts)
	if err != nil {
		return nil, err
	}
	return cp.Execute(context.Background())
}

func runDualParity(t *testing.T, colCol, refCol *collections.Collection, label string, plan QueryPlan) *QueryResult {
	t.Helper()
	got, err := execPlanForTest(t, colCol, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
	if err != nil {
		t.Fatalf("%s columnar Execute: %v", label, err)
	}
	want, err := execPlanForTest(t, refCol, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, OmitRowID: true, SkipOrderByDocIDTieBreak: true})
	if err != nil {
		t.Fatalf("%s reference Execute: %v", label, err)
	}
	assertRowsEqualStrict(t, label, got.Rows, want.Rows)
	return got
}

// TestDictRequirementLatticeAndZeroFilterUnit verifies the join semi-lattice
// ordering (None < EmptyOnly < LengthsOnly < Full), zone-predicate stripping,
// and simple int zero/nonzero filter extraction.
func TestDictRequirementLatticeAndZeroFilterUnit(t *testing.T) {
	if got := mergeDictReq(dictReqEmptyOnly, dictReqLengthsOnly); got != dictReqLengthsOnly {
		t.Fatalf("merge(EmptyOnly, LengthsOnly)=%v want LengthsOnly", got)
	}
	if got := mergeDictReq(dictReqLengthsOnly, dictReqEmptyOnly); got != dictReqLengthsOnly {
		t.Fatalf("merge(LengthsOnly, EmptyOnly)=%v want LengthsOnly", got)
	}
	if got := mergeDictReq(dictReqLengthsOnly, dictReqFull); got != dictReqFull {
		t.Fatalf("merge(LengthsOnly, Full)=%v want Full", got)
	}
	if got := mergeDictReq(dictReqFull, dictReqEmptyOnly); got != dictReqFull {
		t.Fatalf("merge(Full, EmptyOnly)=%v want Full", got)
	}

	// Verify stripLightDictZonePreds drops only empty-string Eq/Neq on light cols
	// when maxScan <= 0, and preserves them (while promoting those columns out of
	// dictReqs) when maxScan > 0.
	zps := []collections.ColumnZonePredicate{
		{Column: "phrase", Op: collections.ColumnZoneOpNeq, IsString: true, StrVal: ""},
		{Column: "url", Op: collections.ColumnZoneOpEq, IsString: true, StrVal: ""},
		{Column: "title", Op: collections.ColumnZoneOpLike, IsString: true, StrVal: "%foo%"},
		{Column: "phrase", Op: collections.ColumnZoneOpNeq, IsString: true, StrVal: "abc"},
		{Column: "counter", Op: collections.ColumnZoneOpEq, IntVal: 42},
	}
	reqs := map[string]collections.ProjectedDictRequirement{
		"phrase": collections.ProjectedDictEmptyOnly,
		"url":    collections.ProjectedDictLengthsOnly,
	}
	stripped, reqsUnbudgeted := stripLightDictZonePreds(zps, reqs, 0)
	if len(stripped) != 3 {
		t.Fatalf("stripped len=%d want 3: %+v", len(stripped), stripped)
	}
	if stripped[0].Column != "title" || stripped[1].StrVal != "abc" || stripped[2].Column != "counter" {
		t.Fatalf("unexpected stripped predicates: %+v", stripped)
	}
	if len(reqsUnbudgeted) != 2 {
		t.Fatalf("unbudgeted dictReqs len=%d want 2: %+v", len(reqsUnbudgeted), reqsUnbudgeted)
	}
	preserved, reqsBudgeted := stripLightDictZonePreds(zps, reqs, 100)
	if len(preserved) != len(zps) {
		t.Fatalf("budgeted zonePreds len=%d want %d", len(preserved), len(zps))
	}
	if len(reqsBudgeted) != 0 {
		t.Fatalf("budgeted dictReqs=%+v want empty/nil", reqsBudgeted)
	}

	// Verify IS NULL / IS NOT NULL promote string slots to dictReqFull.
	nullLevels := make([]dictReqLevel, 2)
	collectFastFilterDictReq([]columnarFastPred{
		{kind: colPredIsNull, slotIdx: 0},
		{kind: colPredIsNotNull, slotIdx: 1},
	}, nullLevels)
	if nullLevels[0] != dictReqFull || nullLevels[1] != dictReqFull {
		t.Fatalf("IS NULL / IS NOT NULL levels=%v want [Full Full]", nullLevels)
	}

	// Verify extractSimpleIntZeroFilter across valid and rejected forms.
	slotMap := map[string]int{"flag": 2}
	compile := func(e *Expr) *CompiledExpr {
		ce, err := CompileExpr(e, func(path string) int {
			if s, ok := slotMap[path]; ok {
				return s
			}
			return -1
		}, nil)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		return ce
	}
	for _, tc := range []struct {
		name        string
		expr        *Expr
		wantOK      bool
		wantSlot    int
		wantNonZero bool
	}{
		{"col_neq_0", Neq(Field("flag"), Lit(Int64Value(0))), true, 2, true},
		{"col_eq_0", Eq(Field("flag"), Lit(Int64Value(0))), true, 2, false},
		{"0_neq_col", Neq(Lit(Int64Value(0)), Field("flag")), true, 2, true},
		{"0_eq_col", Eq(Lit(Int64Value(0)), Field("flag")), true, 2, false},
		{"not_eq_0", Not(Eq(Field("flag"), Lit(Int64Value(0)))), true, 2, true},
		{"not_neq_0", Not(Neq(Field("flag"), Lit(Int64Value(0)))), true, 2, false},
		{"double_not_neq_0", Not(Not(Neq(Field("flag"), Lit(Int64Value(0))))), true, 2, true},
		{"col_neq_1_rejected", Neq(Field("flag"), Lit(Int64Value(1))), false, -1, false},
		{"col_gt_0_rejected", Gt(Field("flag"), Lit(Int64Value(0))), false, -1, false},
		{"str_empty_rejected", Neq(Field("flag"), Lit(StringValue(""))), false, -1, false},
	} {
		slot, nz, ok := extractSimpleIntZeroFilter(compile(tc.expr))
		if ok != tc.wantOK || (ok && (slot != tc.wantSlot || nz != tc.wantNonZero)) {
			t.Fatalf("%s: got (%d,%v,%v) want (%d,%v,%v)", tc.name, slot, nz, ok, tc.wantSlot, tc.wantNonZero, tc.wantOK)
		}
	}
}

// TestColumnarMetadataAggs_ZeroCount_ParityAndColdDescriptorBypass verifies
// Q01-class COUNT(*) / COUNT(col) WHERE int_col <> 0 / int_col = 0 metadata
// aggregation parity, nullable/tombstone fallbacks, and cold 0-byte
// part_descriptor bypass.
func TestColumnarMetadataAggs_ZeroCount_ParityAndColdDescriptorBypass(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "all_zero", "path": "all_zero", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "no_zero", "path": "no_zero", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "mixed_signed", "path": "mixed_signed", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "nullable_flag", "path": "nullable_flag", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "metrics_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("metrics_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "metrics", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("metrics")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Empty table parity.
	emptyRes := runDualParity(t, col0, refCol, "empty_neq_zero", QueryPlan{
		Filter:  Neq(Field("mixed_signed"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}}},
	})
	if len(emptyRes.Rows) != 1 || emptyRes.Rows[0].Values[0].I64 != 0 {
		t.Fatalf("empty table COUNT(*) WHERE mixed_signed <> 0 got %+v, want [0]", emptyRes.Rows)
	}

	// Insert 2 parts into both columnar and reference collections.
	for pIdx := 0; pIdx < 2; pIdx++ {
		const n = 120
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", pIdx, i))
			noZero := int64(i + 1)
			if i%2 == 1 {
				noZero = -noZero
			}
			var mixed int64
			switch i % 3 {
			case 0:
				mixed = 0
			case 1:
				mixed = int64(i + 10)
			case 2:
				mixed = -int64(i + 10)
			}
			var nullFrag string
			switch i % 4 {
			case 0:
				nullFrag = "null"
			case 1:
				nullFrag = "0"
			default:
				nullFrag = fmt.Sprintf("%d", i+1)
			}
			docs[i] = []byte(fmt.Sprintf(
				`{"all_zero":0,"no_zero":%d,"mixed_signed":%d,"nullable_flag":%s}`,
				noZero, mixed, nullFrag,
			))
		}
		if _, err := col0.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col part %d: %v", pIdx, err)
		}
		if _, err := refCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch ref part %d: %v", pIdx, err)
		}
	}
	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	openCol := func() (*collections.Collection, *collections.CollectionManager, func()) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		col, err := mgr.OpenCollection("metrics")
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("OpenCollection: %v", err)
		}
		return col, mgr, func() {
			mgr.PurgeReadCaches()
			_ = mgr.Close()
			_ = cleanup()
		}
	}

	// Cold verification FIRST (before any warm query populates process-wide
	// section-checksum or block caches for dbDir): reopen cleanly, corrupt
	// part_descriptor in part 0 on disk on Unix (where section-scoped mmap
	// avoids whole-file CRC32), prove Q01-class metadata agg succeeds (0 bytes
	// of part_descriptor read), while a normal columnar scan fails closed
	// against part_descriptor checksum. Windows lacks Unix mmap and always
	// verifies the full segment file, so skip only the on-disk byte flip there.
	parts := inspectV4PartsOnDisk(t, dbDir)
	p0 := parts[0]
	if p0.lc.Descriptor.Length <= 0 {
		t.Fatalf("expected non-empty part_descriptor in v4 part")
	}
	coldCol, coldMgr, closeCold := openCol()
	coldClosed := false
	closeColdOnce := func() {
		if !coldClosed {
			coldClosed = true
			closeCold()
		}
	}
	defer closeColdOnce()
	var restoreDesc func()
	if columnPartSectionCorruptionSupported {
		restoreDesc = flipFileByteAt(t, p0.segPath, p0.partOff+int64(p0.lc.Descriptor.Offset+p0.lc.Descriptor.Length/2))
	}
	coldMgr.PurgeReadCaches()
	defer func() {
		if restoreDesc != nil {
			restoreDesc()
		}
	}()

	q01Plan := QueryPlan{
		Filter: Neq(Field("mixed_signed"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{
			{Name: "cnt", Op: AggCountStar},
			{Name: "cnt_col", Op: AggCount, Expr: Field("mixed_signed")},
		}},
	}
	coldRes, err := execPlanForTest(t, coldCol, q01Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("cold Q01 metadata agg should not verify/read part_descriptor, got err=%v", err)
	}
	if len(coldRes.Rows) != 1 || coldRes.Rows[0].Values[0].I64 != 160 || coldRes.Rows[0].Values[1].I64 != 160 {
		t.Fatalf("cold Q01 rows=%+v want [160 160]", coldRes.Rows)
	}
	if coldRes.Stats.PartsTotal != 2 || coldRes.Stats.PartsPruned != 2 || coldRes.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("cold Q01 stats=%+v want PartsTotal=PartsPruned=2 PrimaryDocsRead=0", coldRes.Stats)
	}

	if restoreDesc != nil {
		// Prove the descriptor corruption trips a normal scan (fail-closed!).
		scanPlan := QueryPlan{
			Filter:  Gt(Field("mixed_signed"), Lit(Int64Value(5))),
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "s", Op: AggSum, Expr: Field("mixed_signed")}}},
		}
		if _, err := execPlanForTest(t, coldCol, scanPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1}); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("normal columnar scan over corrupt part_descriptor err=%v want checksum failure", err)
		}
		restoreDesc()
		restoreDesc = nil
	}
	coldMgr.PurgeReadCaches()
	closeColdOnce()

	col, _, closeCol := openCol()
	cases := []struct {
		name       string
		plan       QueryPlan
		expectMeta bool
	}{
		{
			name:       "all_zero_neq0",
			plan:       QueryPlan{Filter: Neq(Field("all_zero"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "all_zero_eq0",
			plan:       QueryPlan{Filter: Eq(Field("all_zero"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "no_zero_neq0",
			plan:       QueryPlan{Filter: Neq(Field("no_zero"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "no_zero_eq0",
			plan:       QueryPlan{Filter: Eq(Field("no_zero"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name: "mixed_neq0_count_star_and_count_col",
			plan: QueryPlan{
				Filter: Neq(Field("mixed_signed"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{
					{Name: "c1", Op: AggCountStar},
					{Name: "c2", Op: AggCount, Expr: Field("mixed_signed")},
				}},
			},
			expectMeta: true,
		},
		{
			name:       "mixed_0_neq_col_reversed",
			plan:       QueryPlan{Filter: Neq(Lit(Int64Value(0)), Field("mixed_signed")), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "mixed_not_eq0",
			plan:       QueryPlan{Filter: Not(Eq(Field("mixed_signed"), Lit(Int64Value(0)))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "mixed_not_neq0",
			plan:       QueryPlan{Filter: Not(Neq(Field("mixed_signed"), Lit(Int64Value(0)))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: true,
		},
		{
			name:       "nullable_neq0_fallback_parity",
			plan:       QueryPlan{Filter: Neq(Field("nullable_flag"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: false,
		},
		{
			name:       "nullable_eq0_fallback_parity",
			plan:       QueryPlan{Filter: Eq(Field("nullable_flag"), Lit(Int64Value(0))), GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}}},
			expectMeta: false,
		},
	}
	for _, tc := range cases {
		res := runDualParity(t, col, refCol, tc.name, tc.plan)
		if tc.expectMeta {
			if res.Stats.PartsTotal == 0 || res.Stats.PartsPruned != res.Stats.PartsTotal {
				t.Fatalf("%s: expected metadata-only execution (PartsPruned==PartsTotal>0), got stats=%+v", tc.name, res.Stats)
			}
		}
	}
	closeCol()

	// Tombstone/delete fallback parity: delete one non-zero row from both collections.
	delCol, _, closeDel := openCol()
	defer closeDel()
	if err := delCol.Delete([]byte("p0-r0001")); err != nil {
		t.Fatalf("Delete col: %v", err)
	}
	if err := refCol.Delete([]byte("p0-r0001")); err != nil {
		t.Fatalf("Delete ref: %v", err)
	}
	afterDel := runDualParity(t, delCol, refCol, "post_delete_neq0", q01Plan)
	if len(afterDel.Rows) != 1 || afterDel.Rows[0].Values[0].I64 != 159 {
		t.Fatalf("post-delete COUNT(*) WHERE mixed_signed <> 0 got %+v want [159]", afterDel.Rows)
	}
}

// TestColumnarDictLengthsOnly_ParityUTF8NullsAndColdDictBypass verifies
// Q27-class length()/octet_length()/bit_length() aggregates with and without
// WHERE col <> ” across ASCII, multi-byte UTF-8 (Cyrillic, CJK, emoji), NULLs,
// and parts without empty strings, plus cold 0-byte part_dictionaries bypass.
func TestColumnarDictLengthsOnly_ParityUTF8NullsAndColdDictBypass(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url_no_empty", "path": "url_no_empty", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url_nullable", "path": "url_nullable", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"}
			],
			"sort_key": [{"column": "grp"}]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "web_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("web_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "web", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("web")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	urlPool := []string{
		"",
		"https://alpha.example.com/a",
		"https://example.com/привет/мир",
		"https://example.com/日本語/テスト",
		"https://example.com/rocket/🚀🔥✨",
		"alpha-ascii-short",
	}
	nonEmptyPool := []string{
		"https://beta.example.com/x",
		"https://example.com/кириллица",
		"https://example.com/漢字",
		"emoji-🎉",
	}

	for pIdx := 0; pIdx < 2; pIdx++ {
		const n = 150
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", pIdx, i))
			grp := int64((i % 5) + pIdx*2)
			u := urlPool[i%len(urlPool)]
			ne := nonEmptyPool[i%len(nonEmptyPool)]
			var nullURL string
			if i%4 == 0 {
				nullURL = "null"
			} else {
				raw, _ := json.Marshal(urlPool[(i+1)%len(urlPool)])
				nullURL = string(raw)
			}
			uJSON, _ := json.Marshal(u)
			neJSON, _ := json.Marshal(ne)
			docs[i] = []byte(fmt.Sprintf(`{"grp":%d,"url":%s,"url_no_empty":%s,"url_nullable":%s}`, grp, uJSON, neJSON, nullURL))
		}
		if _, err := col0.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col part %d: %v", pIdx, err)
		}
		if _, err := refCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch ref part %d: %v", pIdx, err)
		}
	}
	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	openCol := func() (*collections.Collection, *collections.CollectionManager, func()) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		col, err := mgr.OpenCollection("web")
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("OpenCollection: %v", err)
		}
		return col, mgr, func() {
			mgr.PurgeReadCaches()
			_ = mgr.Close()
			_ = cleanup()
		}
	}

	q27Plan := QueryPlan{
		Filter: Neq(Field("url"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("url"))},
				{Name: "cnt", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	q27ByteBitPlan := QueryPlan{
		Filter: Neq(Field("url"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "sum_runes", Op: AggSum, Expr: Call("CHAR_LENGTH", Field("url"))},
				{Name: "min_oct", Op: AggMin, Expr: Call("OCTET_LENGTH", Field("url"))},
				{Name: "max_oct", Op: AggMax, Expr: Call("OCTET_LENGTH", Field("url"))},
				{Name: "sum_bits", Op: AggSum, Expr: Call("BIT_LENGTH", Field("url"))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	globalAllLensPlan := QueryPlan{
		Filter: Neq(Field("url"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("url"))},
				{Name: "sum_l", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
				{Name: "min_b", Op: AggMin, Expr: Call("OCTET_LENGTH", Field("url"))},
				{Name: "max_b", Op: AggMax, Expr: Call("OCTET_LENGTH", Field("url"))},
				{Name: "sum_bits", Op: AggSum, Expr: Call("BIT_LENGTH", Field("url"))},
			},
		},
	}
	noEmptyLenPlan := QueryPlan{
		Filter: Neq(Field("url_no_empty"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("url_no_empty"))},
				{Name: "sum_bits", Op: AggSum, Expr: Call("BIT_LENGTH", Field("url_no_empty"))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	nullableLenPlan := QueryPlan{
		Filter: Neq(Field("url_nullable"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: Call("LENGTH", Field("url_nullable"))},
				{Name: "sum_oct", Op: AggSum, Expr: Call("OCTET_LENGTH", Field("url_nullable"))},
				{Name: "cnt", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	unfilteredNullablePlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_l", Op: AggSum, Expr: Call("LENGTH", Field("url_nullable"))},
				{Name: "sum_oct", Op: AggSum, Expr: Call("OCTET_LENGTH", Field("url_nullable"))},
				{Name: "cnt_all", Op: AggCountStar},
			},
		},
	}

	// Cold bypass verification FIRST (before any warm query touches dbDir):
	// corrupt `url` dictionary payload on disk in part 0 while coldCol is open,
	// prove LengthsOnly queries NEVER touch part_dictionaries (exact parity vs
	// refCol), while a promoted LIKE query on `url` FAILS CLOSED with checksum error!
	parts := inspectV4PartsOnDisk(t, dbDir)
	p0 := parts[0]
	urlColMeta, ok := p0.columnContract("url")
	if !ok || urlColMeta.DictionarySection.Length <= 0 {
		t.Fatalf("missing v4 per-column dictionary metadata for url: %+v", p0.lc.Columns)
	}
	coldCol, coldMgr, closeCold := openCol()
	coldClosed := false
	closeColdOnce := func() {
		if !coldClosed {
			coldClosed = true
			closeCold()
		}
	}
	defer closeColdOnce()
	var restoreURLDict func()
	if columnPartSectionCorruptionSupported {
		restoreURLDict = flipFileByteAt(t, p0.segPath, p0.partOff+int64(urlColMeta.DictionarySection.Offset+urlColMeta.DictionarySection.Length/2))
	}
	coldMgr.PurgeReadCaches()
	defer func() {
		if restoreURLDict != nil {
			restoreURLDict()
		}
	}()

	execOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	runDualParity(t, coldCol, refCol, "cold_q27_avg_length", q27Plan)
	runDualParity(t, coldCol, refCol, "cold_q27_byte_bit_lengths", q27ByteBitPlan)
	runDualParity(t, coldCol, refCol, "cold_global_all_lengths", globalAllLensPlan)

	promotedPlan := QueryPlan{
		Filter: And(
			Neq(Field("url"), Lit(StringValue(""))),
			Like(Field("url"), "%alpha%"),
		),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}}},
	}
	if restoreURLDict != nil {
		if _, err := execPlanForTest(t, coldCol, promotedPlan, execOpts); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("promoted LIKE query over corrupt url part_dictionaries err=%v want checksum failure", err)
		}
		restoreURLDict()
		restoreURLDict = nil
	}
	coldMgr.PurgeReadCaches()
	closeColdOnce()

	// Clean parity across remaining columns and promoted LIKE query.
	col, _, closeCol := openCol()
	defer closeCol()
	runDualParity(t, col, refCol, "no_empty_lengths", noEmptyLenPlan)
	runDualParity(t, col, refCol, "nullable_filtered_lengths", nullableLenPlan)
	runDualParity(t, col, refCol, "nullable_unfiltered_lengths", unfilteredNullablePlan)
	runDualParity(t, col, refCol, "promoted_like_restored", promotedPlan)
}

// TestColumnarDictEmptyOnly_ParityRadixMultiKeyTopNAndColdDLENBypass verifies
// Q30/Q31/Q22-class EmptyOnly bypass: 0 bytes of `phrase` part_dictionaries AND
// 0 bytes of `phrase` DLEN per-column payload read/verified, exact parity across
// radix GROUP BY, global COUNT, Q22-style mixed LIKE+EmptyOnly, TopN, pair-hash
// COUNT(DISTINCT), NULLs, EmptyCode == -1, and clean promotion to ProjectedDictFull.
func TestColumnarDictEmptyOnly_ParityRadixMultiKeyTopNAndColdDLENBypass(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k1", "path": "k1", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "k2", "path": "k2", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "v1", "path": "v1", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "v2", "path": "v2", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "phrase", "path": "phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "non_empty_phrase", "path": "non_empty_phrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "opt_phrase", "path": "opt_phrase", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "title", "path": "title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			],
			"sort_key": [{"column": "k1"}, {"column": "k2"}]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "events_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("events_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "events", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	phrases := []string{"", "treedb", "clickbench", "", "голанг", "日本語検索"}
	titles := []string{"Welcome to Google Search", "TreeDB Docs", "Google Cloud News", "Random Page"}
	urls := []string{"https://news.example.com/1", "https://mail.google.com/inbox", "https://docs.treedb.dev/q22", "https://www.google.org/x"}

	for pIdx := 0; pIdx < 2; pIdx++ {
		const n = 160
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", pIdx, i))
			k1 := int64(i%7 + pIdx*3)
			k2 := int64((i*13)%19 + pIdx*100)
			v1 := int64(i % 2)
			v2 := int64(800 + (i%5)*200)
			ph := phrases[i%len(phrases)]
			ne := fmt.Sprintf("nonempty-%03d", i%17)
			ti := titles[i%len(titles)]
			ur := urls[i%len(urls)]
			var optFrag string
			switch i % 4 {
			case 0:
				optFrag = "null"
			case 1:
				optFrag = `""`
			default:
				raw, _ := json.Marshal(fmt.Sprintf("opt-%d", i%9))
				optFrag = string(raw)
			}
			phJSON, _ := json.Marshal(ph)
			neJSON, _ := json.Marshal(ne)
			tiJSON, _ := json.Marshal(ti)
			urJSON, _ := json.Marshal(ur)
			docs[i] = []byte(fmt.Sprintf(
				`{"k1":%d,"k2":%d,"v1":%d,"v2":%d,"phrase":%s,"non_empty_phrase":%s,"opt_phrase":%s,"title":%s,"url":%s}`,
				k1, k2, v1, v2, phJSON, neJSON, optFrag, tiJSON, urJSON,
			))
		}
		if _, err := col0.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch col part %d: %v", pIdx, err)
		}
		if _, err := refCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch ref part %d: %v", pIdx, err)
		}
	}
	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	openCol := func() (*collections.Collection, *collections.CollectionManager, func()) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		col, err := mgr.OpenCollection("events")
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("OpenCollection: %v", err)
		}
		return col, mgr, func() {
			mgr.PurgeReadCaches()
			_ = mgr.Close()
			_ = cleanup()
		}
	}

	q30Plan := QueryPlan{
		Filter: Neq(Field("phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k1")},
				{Name: "k2", Expr: Field("k2")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s1", Op: AggSum, Expr: Field("v1")},
				{Name: "a2", Op: AggAvg, Expr: Field("v2")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k1"},
			{Field: "k2"},
		},
		Limit: 10,
	}
	q30EqEmptyPlan := QueryPlan{
		Filter: Eq(Field("phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k1")},
				{Name: "k2", Expr: Field("k2")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}, {Field: "k2"}},
	}
	q30NoEmptyCodeNeq := QueryPlan{
		Filter: Neq(Field("non_empty_phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k1")},
				{Name: "k2", Expr: Field("k2")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}, {Field: "k2"}},
	}
	q30NoEmptyCodeEq := QueryPlan{
		Filter: Eq(Field("non_empty_phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k1", Expr: Field("k1")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}},
	}
	q30NullableNeq := QueryPlan{
		Filter: Neq(Field("opt_phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k1", Expr: Field("k1")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}},
	}
	q30NullableEq := QueryPlan{
		Filter: Eq(Field("opt_phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k1", Expr: Field("k1")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}},
	}
	q22StyleMixedPlan := QueryPlan{
		Filter: And(
			And(
				Like(Field("title"), "%Google%"),
				&Expr{Kind: ExprLike, Child: Field("url"), Pattern: "%.google.%", Negated: true},
			),
			Neq(Field("phrase"), Lit(StringValue(""))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k1", Expr: Field("k1")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "u", Op: AggCountDistinct, Expr: Field("k2")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "k1"}},
	}
	countNeqPlan := QueryPlan{
		Filter:  Neq(Field("phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	countEqPlan := QueryPlan{
		Filter:  Eq(Field("phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
	}
	topNEmptyOnlyPlan := QueryPlan{
		Filter: Neq(Field("phrase"), Lit(StringValue(""))),
		PostProject: []NamedExpr{
			{Name: "k1", Expr: Field("k1")},
			{Name: "k2", Expr: Field("k2")},
		},
		OrderBy: []OrderBySpec{
			{Field: "k2", Desc: true},
			{Field: "k1"},
		},
		Limit: 8,
	}
	promotedGroupByPlan := QueryPlan{
		Filter: Neq(Field("phrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "phrase", Expr: Field("phrase")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "phrase"}},
	}

	// Cold verification FIRST (before any warm query touches dbDir): corrupt
	// BOTH `phrase` part_dictionaries AND `phrase` DLEN per-column payload
	// (leaving DLEN index header intact!), and prove EmptyOnly queries NEVER
	// read/verify `phrase` dict OR DLEN payload (with exact parity vs refCol)!
	parts := inspectV4PartsOnDisk(t, dbDir)
	p0 := parts[0]
	phraseColMeta, ok := p0.columnContract("phrase")
	phraseDictSec := phraseColMeta.DictionarySection
	if !ok || phraseDictSec.Length <= 0 {
		t.Fatalf("missing phrase per-column dictionary in v4 part")
	}
	if !p0.hasDLEN {
		t.Fatalf("expected v4 part to contain DLEN section")
	}
	phraseDLENMeta, ok := p0.dlenIdx.Column("phrase")
	if !ok || phraseDLENMeta.PayloadLen == 0 {
		t.Fatalf("missing phrase DLEN payload meta: ok=%v meta=%+v", ok, phraseDLENMeta)
	}
	phraseDLENPayloadOff := p0.partOff + int64(p0.dlenSec.Offset) + int64(phraseDLENMeta.SectionPayloadOffset(p0.dlenIdx.TableBytes)) + int64(phraseDLENMeta.PayloadLen/2)

	coldCol, coldMgr, closeCold := openCol()
	coldClosed := false
	closeColdOnce := func() {
		if !coldClosed {
			coldClosed = true
			closeCold()
		}
	}
	defer closeColdOnce()
	var restorePhraseDict, restorePhraseDLEN func()
	if columnPartSectionCorruptionSupported {
		restorePhraseDict = flipFileByteAt(t, p0.segPath, p0.partOff+int64(phraseDictSec.Offset+phraseDictSec.Length/2))
		restorePhraseDLEN = flipFileByteAt(t, p0.segPath, phraseDLENPayloadOff)
	}
	coldMgr.PurgeReadCaches()
	defer func() {
		if restorePhraseDLEN != nil {
			restorePhraseDLEN()
		}
		if restorePhraseDict != nil {
			restorePhraseDict()
		}
	}()

	execOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	runDualParity(t, coldCol, refCol, "cold_q30_neq_empty", q30Plan)
	runDualParity(t, coldCol, refCol, "cold_q30_eq_empty", q30EqEmptyPlan)
	runDualParity(t, coldCol, refCol, "cold_q22_mixed_like_empty_only", q22StyleMixedPlan)
	runDualParity(t, coldCol, refCol, "cold_count_neq_empty", countNeqPlan)
	runDualParity(t, coldCol, refCol, "cold_count_eq_empty", countEqPlan)
	runDualParity(t, coldCol, refCol, "cold_topn_empty_only", topNEmptyOnlyPlan)

	if restorePhraseDLEN != nil {
		// Prove corrupt phrase DLEN payload DOES fail closed when LengthsOnly is requested!
		phraseLenPlan := QueryPlan{
			GroupBy: &GroupBySpec{Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Call("LENGTH", Field("phrase"))},
			}},
		}
		if _, err := execPlanForTest(t, coldCol, phraseLenPlan, execOpts); err == nil || !strings.Contains(err.Error(), "crc32") {
			t.Fatalf("LengthsOnly over corrupt phrase DLEN payload err=%v want crc32 failure", err)
		}

		// Restore DLEN payload (keeping phrase part_dictionaries corrupt) and prove
		// promoted GROUP BY phrase fails closed against corrupt phrase part_dictionaries!
		restorePhraseDLEN()
		restorePhraseDLEN = nil
		coldMgr.PurgeReadCaches()
	}

	if restorePhraseDict != nil {
		if _, err := execPlanForTest(t, coldCol, promotedGroupByPlan, execOpts); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("promoted GROUP BY phrase over corrupt phrase part_dictionaries err=%v want checksum failure", err)
		}

		// Restore phrase dict, purge caches, and confirm full parity across all plans.
		restorePhraseDict()
		restorePhraseDict = nil
	}
	coldMgr.PurgeReadCaches()
	closeColdOnce()

	col, _, closeCol := openCol()
	defer closeCol()
	runDualParity(t, col, refCol, "q30_no_empty_code_neq", q30NoEmptyCodeNeq)
	gotImpossible := runDualParity(t, col, refCol, "q30_no_empty_code_eq", q30NoEmptyCodeEq)
	if len(gotImpossible.Rows) != 0 {
		t.Fatalf("expected 0 rows for non_empty_phrase = '', got %+v", gotImpossible.Rows)
	}
	runDualParity(t, col, refCol, "q30_nullable_neq", q30NullableNeq)
	runDualParity(t, col, refCol, "q30_nullable_eq", q30NullableEq)
	runDualParity(t, col, refCol, "restored_promoted_groupby_phrase", promotedGroupByPlan)
}

// TestColumnarDictLengthsOnly_ResidualFilterAndMixedAggsRegression verifies:
//  1. Pushed + infallible residual filter with SUM(LENGTH(s)) / COUNT(LENGTH(s))
//     retains full dictionaries so row aggregation produces exact non-NULL results.
//  2. Mixed aggregates like SUM(LENGTH(s)), MIN(other_str) validate input column
//     types upfront and keep full dictionaries without restarting after charging
//     MaxScanDocs.
func TestColumnarDictLengthsOnly_ResidualFilterAndMixedAggsRegression(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "other_str", "path": "other_str", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "len_reg_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("len_reg_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "len_reg", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("len_reg")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalRows = 120
	urls := []string{"alpha", "привет", "日本語", "rocket🚀", "https://example.org/p"}
	others := []string{"zeta", "beta", "alpha", "omega", "gamma"}
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%04d", i))
		uJSON, _ := json.Marshal(urls[i%len(urls)])
		oJSON, _ := json.Marshal(others[i%len(others)])
		docs[i] = []byte(fmt.Sprintf(`{"grp":%d,"url":%s,"other_str":%s}`, i%6, uJSON, oJSON))
	}
	if _, err := col0.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch col: %v", err)
	}
	if _, err := refCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch ref: %v", err)
	}
	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		mgr.PurgeReadCaches()
		_ = mgr.Close()
		_ = cleanup()
	}()
	col, err := mgr.OpenCollection("len_reg")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 1. Pushed predicate + infallible residual + SUM(LENGTH(url)) / COUNT(LENGTH(url)).
	residualPlan := QueryPlan{
		Filter: And(
			Gte(Field("grp"), Lit(Int64Value(0))),
			Gt(&Expr{Kind: ExprBinary, BinOp: OpAdd, Left: Field("grp"), Right: Lit(Int64Value(1))}, Lit(Int64Value(2))),
		),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
				{Name: "cnt_len", Op: AggCount, Expr: Call("LENGTH", Field("url"))},
			},
		},
	}
	resResidual := runDualParity(t, col, refCol, "pushed_plus_residual_length_agg", residualPlan)
	if len(resResidual.Rows) != 1 || resResidual.Rows[0].Values[0].Kind != KindInt64 || resResidual.Rows[0].Values[0].I64 <= 0 || resResidual.Rows[0].Values[1].I64 != 80 {
		t.Fatalf("unexpected pushed_plus_residual_length_agg result: %+v", resResidual.Rows)
	}

	// 2. Mixed SUM(LENGTH(url)), MIN(other_str) (global + grouped) with tight MaxScanDocs == totalRows.
	mixedGlobalPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
				{Name: "min_other", Op: AggMin, Expr: Field("other_str")},
			},
		},
	}
	wantMixedGlobal := runDualParity(t, col, refCol, "mixed_length_and_min_string_global", mixedGlobalPlan)
	mgr.PurgeReadCaches()
	gotBudgeted, err := execPlanForTest(t, col, mixedGlobalPlan, QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  1,
		MaxScanDocs:              totalRows,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	})
	if err != nil {
		t.Fatalf("mixed SUM(LENGTH(url)), MIN(other_str) with MaxScanDocs=%d must not restart/exceed budget, got err=%v", totalRows, err)
	}
	assertRowsEqualStrict(t, "mixed_length_min_string_budgeted", gotBudgeted.Rows, wantMixedGlobal.Rows)

	mixedGroupedPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{
				{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
				{Name: "min_other", Op: AggMin, Expr: Field("other_str")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	wantMixedGrouped := runDualParity(t, col, refCol, "mixed_length_and_min_string_grouped", mixedGroupedPlan)
	mgr.PurgeReadCaches()
	gotGroupedBudgeted, err := execPlanForTest(t, col, mixedGroupedPlan, QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  1,
		MaxScanDocs:              totalRows,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	})
	if err != nil {
		t.Fatalf("grouped mixed SUM(LENGTH(url)), MIN(other_str) with MaxScanDocs=%d err=%v", totalRows, err)
	}
	assertRowsEqualStrict(t, "mixed_grouped_budgeted", gotGroupedBudgeted.Rows, wantMixedGrouped.Rows)

	// 3. Mixed SameDictField + other-column LENGTH (e.g. SELECT other_str, MIN(other_str),
	// SUM(LENGTH(url)) GROUP BY other_str, and SELECT grp, MIN(grp), SUM(LENGTH(url)) GROUP BY grp)
	// must decline LengthsOnly upfront so budgeted scans never restart.
	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "mixed_same_dict_field_and_other_length",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "other_str", Expr: Field("other_str")}},
					Aggs: []AggSpec{
						{Name: "min_s", Op: AggMin, Expr: Field("other_str")},
						{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
					},
				},
				OrderBy: []OrderBySpec{{Field: "other_str"}},
			},
		},
		{
			name: "mixed_same_int_field_and_other_length",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
					Aggs: []AggSpec{
						{Name: "min_g", Op: AggMin, Expr: Field("grp")},
						{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
					},
				},
				OrderBy: []OrderBySpec{{Field: "grp"}},
			},
		},
	} {
		want := runDualParity(t, col, refCol, tc.name, tc.plan)
		mgr.PurgeReadCaches()
		got, err := execPlanForTest(t, col, tc.plan, QueryOptions{
			NullSemantics:            NullSemanticsSQL,
			Workers:                  1,
			MaxScanDocs:              totalRows,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
		})
		if err != nil {
			t.Fatalf("%s with MaxScanDocs=%d must not restart/exceed budget, got err=%v", tc.name, totalRows, err)
		}
		assertRowsEqualStrict(t, tc.name+"_budgeted", got.Rows, want.Rows)
	}

	// 4. Large key dictionary + few matching groups + tight MaxMemoryBytes +
	// one-pass MaxScanDocs must NOT bail out on key-dict scratch budget and
	// restart after charging the scan.
	bigKeyPlan := QueryPlan{
		Filter: Eq(Field("grp"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "other_str", Expr: Field("other_str")}},
			Aggs: []AggSpec{
				{Name: "sum_len", Op: AggSum, Expr: Call("OCTET_LENGTH", Field("url"))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "other_str"}},
	}
	// Verify dictEvalPlanSupportsLengthsOnly still rejects SameDictField when !sameColOnly
	// even on unbudgeted scans (maxScan == 0).
	cpSameDictMixed, err := Compile(col, nil, QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "other_str", Expr: Field("other_str")}},
			Aggs: []AggSpec{
				{Name: "min_s", Op: AggMin, Expr: Field("other_str")},
				{Name: "sum_len", Op: AggSum, Expr: Call("LENGTH", Field("url"))},
			},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile mixed SameDictField: %v", err)
	}
	if dp, ok := cpSameDictMixed.compileColumnarDictEvalPlan(); ok && cpSameDictMixed.dictEvalPlanSupportsLengthsOnly(dp) {
		t.Fatalf("dictEvalPlanSupportsLengthsOnly must reject !sameColOnly plan containing SameDictField")
	}

	// Build a second collection with a wide key dictionary (10000 distinct keys)
	// where only 2 keys match grp == 0, and run with tight MaxMemoryBytes (512 KiB)
	// where keyDictLen*(1*32+1) = 330,000 > MaxMemoryBytes/2 = 262,144 alongside
	// one-pass MaxScanDocs == 10000.
	wideDir := t.TempDir()
	dWide, cleanupWide, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: wideDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open wide db: %v", err)
	}
	mgrWide := collections.NewCollectionManager(dWide)
	defer func() {
		mgrWide.PurgeReadCaches()
		_ = mgrWide.Close()
		_ = cleanupWide()
	}()
	if _, err := mgrWide.CreateCollection(&collections.CollectionMeta{Name: "wide_len", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection wide_len: %v", err)
	}
	wideCol, err := mgrWide.OpenCollection("wide_len")
	if err != nil {
		t.Fatalf("OpenCollection wide_len: %v", err)
	}
	const wideRows = 10000
	wIDs := make([][]byte, wideRows)
	wDocs := make([][]byte, wideRows)
	for i := 0; i < wideRows; i++ {
		wIDs[i] = []byte(fmt.Sprintf("w%05d", i))
		g := int64(1 + (i % 5))
		k := fmt.Sprintf("wide-key-%05d", i)
		if i < 2 {
			g = 0
		}
		uJSON, _ := json.Marshal(urls[i%len(urls)])
		kJSON, _ := json.Marshal(k)
		wDocs[i] = []byte(fmt.Sprintf(`{"grp":%d,"url":%s,"other_str":%s}`, g, uJSON, kJSON))
	}
	if _, err := wideCol.InsertBatch(wIDs, wDocs); err != nil {
		t.Fatalf("InsertBatch wide_len: %v", err)
	}
	wantWide, err := execPlanForTest(t, wideCol, bigKeyPlan, QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  1,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	})
	if err != nil {
		t.Fatalf("wide baseline Execute: %v", err)
	}
	mgrWide.PurgeReadCaches()
	// 10000 * (32 + 1) = 330,000 bytes > (512 KiB)/2 = 262,144 bytes, triggering
	// the key-dict scratch bailout in accumulateDictKeyDictLenPart while 2
	// matching groups easily fit in 512 KiB row aggregation in a single scan.
	gotWide, err := execPlanForTest(t, wideCol, bigKeyPlan, QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  1,
		MaxMemoryBytes:           512 * 1024,
		MaxScanDocs:              wideRows,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	})
	if err != nil {
		t.Fatalf("wide key dict with tight MaxMemoryBytes and one-pass MaxScanDocs=%d failed: %v", wideRows, err)
	}
	assertRowsEqualStrict(t, "wide_key_tight_mem_budgeted", gotWide.Rows, wantWide.Rows)
}

// TestColumnarDictNullPredicates_ColdDLENParity verifies that IS NULL and
// IS NOT NULL on nullable and non-nullable dictionary string columns preserve
// exact SQL semantics on cold v4 DLEN parts.
func TestColumnarDictNullPredicates_ColdDLENParity(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "opt_str", "path": "opt_str", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "req_str", "path": "req_str", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "nulls_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("nulls_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "nulls", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("nulls")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 160
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("r%04d", i))
		var optFrag string
		switch i % 4 {
		case 0:
			optFrag = "null"
		case 1:
			optFrag = `""`
		default:
			raw, _ := json.Marshal(fmt.Sprintf("val-%02d", i%11))
			optFrag = string(raw)
		}
		reqJSON, _ := json.Marshal(fmt.Sprintf("req-%02d", i%7))
		docs[i] = []byte(fmt.Sprintf(`{"grp":%d,"opt_str":%s,"req_str":%s}`, i%5, optFrag, reqJSON))
	}
	if _, err := col0.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch col: %v", err)
	}
	if _, err := refCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch ref: %v", err)
	}
	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		mgr.PurgeReadCaches()
		_ = mgr.Close()
		_ = cleanup()
	}()
	col, err := mgr.OpenCollection("nulls")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	cases := []struct {
		name string
		plan QueryPlan
		want int64
	}{
		{
			name: "opt_str_is_null",
			plan: QueryPlan{
				Filter:  IsNull(Field("opt_str")),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
			want: 40,
		},
		{
			name: "opt_str_is_not_null",
			plan: QueryPlan{
				Filter:  IsNotNull(Field("opt_str")),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
			want: 120,
		},
		{
			name: "req_str_is_not_null",
			plan: QueryPlan{
				Filter:  IsNotNull(Field("req_str")),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
			want: 160,
		},
		{
			name: "opt_str_is_not_null_and_neq_empty",
			plan: QueryPlan{
				Filter:  And(IsNotNull(Field("opt_str")), Neq(Field("opt_str"), Lit(StringValue("")))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
			want: 80,
		},
	}
	for _, tc := range cases {
		mgr.PurgeReadCaches()
		res := runDualParity(t, col, refCol, tc.name, tc.plan)
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != tc.want {
			t.Fatalf("%s got %+v want [%d]", tc.name, res.Rows, tc.want)
		}
	}

	mgr.PurgeReadCaches()
	runDualParity(t, col, refCol, "opt_str_is_not_null_sum_length", QueryPlan{
		Filter: IsNotNull(Field("opt_str")),
		GroupBy: &GroupBySpec{Aggs: []AggSpec{
			{Name: "s", Op: AggSum, Expr: Call("LENGTH", Field("opt_str"))},
			{Name: "c", Op: AggCountStar},
		}},
	})
}

// TestColumnarBudgetedScan_ZeroCountAndEmptyStringZonePruning verifies that
// MaxScanDocs > 0 preserves part-level zone pruning for both filtered ZeroCount
// queries (WHERE n = 0) and empty-string predicates (WHERE s = ”) across scalar
// aggregates, grouped scans, global string COUNT(DISTINCT), and partitioned dict
// aggregation.
func TestColumnarBudgetedScan_ZeroCountAndEmptyStringZonePruning(t *testing.T) {
	dbDir := t.TempDir()
	refDir := t.TempDir()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "n", "path": "n", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "s", "path": "s", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}

	dRef, cleanupRef, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: refDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("open ref db: %v", err)
	}
	mgrRef := collections.NewCollectionManager(dRef)
	defer func() {
		_ = mgrRef.Close()
		_ = cleanupRef()
	}()
	if _, err := mgrRef.CreateCollection(&collections.CollectionMeta{Name: "budget_ref"}); err != nil {
		t.Fatalf("CreateCollection ref: %v", err)
	}
	refCol, err := mgrRef.OpenCollection("budget_ref")
	if err != nil {
		t.Fatalf("OpenCollection ref: %v", err)
	}

	d0, cleanup0, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr0 := collections.NewCollectionManager(d0)
	if _, err := mgr0.CreateCollection(&collections.CollectionMeta{Name: "budget", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col0, err := mgr0.OpenCollection("budget")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Part 0: 120 rows where n in [10..129] (never 0) and s is non-empty (never "").
	const part0Rows = 120
	ids0 := make([][]byte, part0Rows)
	docs0 := make([][]byte, part0Rows)
	for i := 0; i < part0Rows; i++ {
		ids0[i] = []byte(fmt.Sprintf("p0-r%04d", i))
		docs0[i] = []byte(fmt.Sprintf(`{"grp":%d,"n":%d,"s":"nonempty-%03d","tag":"p0-t%d"}`, i%4, i+10, i, i%9))
	}
	if _, err := col0.InsertBatch(ids0, docs0); err != nil {
		t.Fatalf("InsertBatch col part0: %v", err)
	}
	if _, err := refCol.InsertBatch(ids0, docs0); err != nil {
		t.Fatalf("InsertBatch ref part0: %v", err)
	}

	// Part 1: 20 rows where n == 0 and s == "".
	const part1Rows = 20
	ids1 := make([][]byte, part1Rows)
	docs1 := make([][]byte, part1Rows)
	for i := 0; i < part1Rows; i++ {
		ids1[i] = []byte(fmt.Sprintf("p1-r%04d", i))
		docs1[i] = []byte(fmt.Sprintf(`{"grp":%d,"n":0,"s":"","tag":"p1-t%d"}`, i%4, i%5))
	}
	if _, err := col0.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch col part1: %v", err)
	}
	if _, err := refCol.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch ref part1: %v", err)
	}

	mgr0.PurgeReadCaches()
	_ = mgr0.Close()
	_ = cleanup0()

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dbDir, BackgroundCheckpointInterval: -1, BackgroundCheckpointIdleDuration: -1})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		mgr.PurgeReadCaches()
		_ = mgr.Close()
		_ = cleanup()
	}()
	col, err := mgr.OpenCollection("budget")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// MaxScanDocs=50 is strictly smaller than Part 0 (120 rows) and larger than
	// Part 1 (20 rows), so every budgeted query MUST zone-prune Part 0.
	budgetOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		MaxScanDocs:              50,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	refOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  1,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	budgetCases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "zero_count_eq0_budgeted_zone_prune",
			plan: QueryPlan{
				Filter:  Eq(Field("n"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
		},
		{
			name: "empty_string_scalar_count_budgeted_zone_prune",
			plan: QueryPlan{
				Filter:  Eq(Field("s"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
			},
		},
		{
			name: "empty_string_groupby_int_budgeted_zone_prune",
			plan: QueryPlan{
				Filter: Eq(Field("s"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "grp"}},
			},
		},
		{
			name: "empty_string_global_count_distinct_budgeted_zone_prune",
			plan: QueryPlan{
				Filter: Eq(Field("s"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("tag")}},
				},
			},
		},
		{
			name: "empty_string_groupby_dict_budgeted_zone_prune",
			plan: QueryPlan{
				Filter: Eq(Field("s"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "tag", Expr: Field("tag")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "tag"}},
			},
		},
	}

	for _, tc := range budgetCases {
		mgr.PurgeReadCaches()
		got, err := execPlanForTest(t, col, tc.plan, budgetOpts)
		if err != nil {
			t.Fatalf("%s budgeted Execute failed (Part 0 not zone-pruned?): %v", tc.name, err)
		}
		want, err := execPlanForTest(t, refCol, tc.plan, refOpts)
		if err != nil {
			t.Fatalf("%s reference Execute: %v", tc.name, err)
		}
		assertRowsEqualStrict(t, tc.name, got.Rows, want.Rows)
		if got.Stats.RowsExamined > budgetOpts.MaxScanDocs {
			t.Fatalf("%s RowsExamined=%d exceeded MaxScanDocs=%d", tc.name, got.Stats.RowsExamined, budgetOpts.MaxScanDocs)
		}
	}
}
