package query

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestChoosePairL2Layout_192cPhase1Cap(t *testing.T) {
	isPow2 := func(n int) bool { return n > 0 && n&(n-1) == 0 }

	const (
		memUnbounded int64 = 0
		mem64GiB     int64 = 64 << 30
		mem64MiB     int64 = DefaultMaxMemoryBytes
		mem8MiB      int64 = 8 << 20
		mem2MiB      int64 = 2 << 20
		memTiny      int64 = 256
	)

	// Unbounded and large budgets preserve 512 partitions for <= 256 workers
	// and default stage/chunk sizes.
	for _, w := range []int{1, 8, 16, 48, 64, 192} {
		for _, maxMem := range []int64{memUnbounded, mem64GiB} {
			np, sc, cc := choosePairL2Layout(w, maxMem)
			if np != pairL2DefaultParts || sc != pairL2DefaultStage || cc != pairL2DefaultChunk {
				t.Fatalf("choosePairL2Layout(w=%d, mem=%d) = (%d, %d, %d), want (%d, %d, %d)",
					w, maxMem, np, sc, cc, pairL2DefaultParts, pairL2DefaultStage, pairL2DefaultChunk)
			}
		}
	}

	// Default 64 MiB budget at 192 workers: Phase-1 scatter is capped at 48
	// workers so numParts stays 512, stageCap stays full 32 (hitting
	// pairL2StagePool), and chunkCap gets 4x larger (64 instead of 16).
	np192, sc192, cc192 := choosePairL2Layout(192, mem64MiB)
	if np192 != 512 || sc192 != pairL2DefaultStage || cc192 != 64 {
		t.Fatalf("choosePairL2Layout(192, 64MiB) = (%d, %d, %d), want (512, %d, 64)",
			np192, sc192, cc192, pairL2DefaultStage)
	}
	stageBytes192 := int64(phase1ScatterWorkers(192)) * int64(np192) * int64(sc192) * 16
	if stageBytes192 > mem64MiB/4 {
		t.Fatalf("192c default 64MiB Phase-1 stageBytes=%d exceeds maxMem/4=%d", stageBytes192, mem64MiB/4)
	}

	// Because workers=48, 64, 192 all share phase1ScatterWorkers=48 and
	// phase2TargetParts=512, they must produce identical layouts across all budgets.
	for _, maxMem := range []int64{memUnbounded, mem64GiB, mem64MiB, mem8MiB, mem2MiB, memTiny} {
		np48, sc48, cc48 := choosePairL2Layout(48, maxMem)
		for _, w := range []int{64, 192} {
			np, sc, cc := choosePairL2Layout(w, maxMem)
			if np != np48 || sc != sc48 || cc != cc48 {
				t.Fatalf("layout mismatch for maxMem=%d: w=%d got (%d,%d,%d), w=48 got (%d,%d,%d)",
					maxMem, w, np, sc, cc, np48, sc48, cc48)
			}
		}
	}

	// Tight budgets must keep valid power-of-two partition counts, chunkCap >= stageCap,
	// and bounded Phase-1 stage footprint across all worker counts.
	for _, w := range []int{1, 8, 16, 48, 64, 192} {
		p1 := phase1ScatterWorkers(w)
		for _, maxMem := range []int64{mem8MiB, mem2MiB} {
			np, sc, cc := choosePairL2Layout(w, maxMem)
			if !isPow2(np) || np < 1 || np > pairL2MaxParts || sc < 4 || cc < sc {
				t.Fatalf("choosePairL2Layout(w=%d, mem=%d) invalid (%d, %d, %d)", w, maxMem, np, sc, cc)
			}
			stageBytes := int64(p1) * int64(np) * int64(sc) * 16
			if stageBytes > maxMem/4 {
				t.Fatalf("choosePairL2Layout(w=%d, mem=%d) Phase-1 stageBytes=%d > maxMem/4=%d (%d,%d,%d)",
					w, maxMem, stageBytes, maxMem/4, np, sc, cc)
			}
		}
		npTiny, scTiny, ccTiny := choosePairL2Layout(w, memTiny)
		if npTiny != 1 || scTiny != 4 || ccTiny < scTiny {
			t.Fatalf("choosePairL2Layout(w=%d, tiny) = (%d, %d, %d), want (1, 4, >=4)", w, npTiny, scTiny, ccTiny)
		}
	}
}

func openPairHash192cTestCollection(t *testing.T, name string, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "NullKey", "path": "NullKey", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "NullUserID", "path": "NullUserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "MetricA", "path": "MetricA", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "MetricB", "path": "MetricB", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "Host", "path": "Host", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "MobileModel", "path": "MobileModel", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    name,
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("open collection: %v", err)
	}

	for part := 0; part < numParts; part++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			i := part*rowsPerPart + j
			regionID := int64((i * 19) % 160)
			if i%5 == 0 {
				regionID = int64(i % 7) // hot skewed keys
			}
			userID := int64((i*131 + part*17) % 1400)
			metricA := int64((i%47)*3 - 20)
			metricB := int64((i%31)*7 + 5)
			var host string
			if i%4 == 0 {
				host = fmt.Sprintf("hot-%02d.example.com", i%6)
			} else {
				host = fmt.Sprintf("site-%03d.example.org", (i*23)%240)
			}
			var mobile string
			if i%9 == 0 {
				mobile = ""
			} else {
				mobile = fmt.Sprintf("model-%03d", (i*29)%150)
			}
			tag := int64(i % 10)
			doc := map[string]any{
				"RegionID":    regionID,
				"UserID":      userID,
				"MetricA":     metricA,
				"MetricB":     metricB,
				"Host":        host,
				"MobileModel": mobile,
				"Tag":         tag,
			}
			if i%37 == 0 {
				doc["NullKey"] = nil
			} else {
				doc["NullKey"] = regionID % 40
			}
			if i%23 == 0 {
				doc["NullUserID"] = nil
			} else {
				doc["NullUserID"] = userID
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				t.Fatalf("marshal row %d: %v", i, err)
			}
			ids[j] = []byte(fmt.Sprintf("r-%06d", i))
			docs[j] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("InsertBatch part %d: %v", part, err)
		}
	}

	return mgr, col, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func TestPairHashCountDistinct_192cParityAndTightBudget(t *testing.T) {
	ctx := context.Background()
	// 12 parts ensures >= 8 active Phase-1 workers at Workers=64/192 so the
	// parallel post-Phase-1 worker-state flush path is always exercised under -race.
	mgr, col, cleanup := openPairHash192cTestCollection(t, "pairhash_192c_parity", 12, 512)
	defer cleanup()

	type queryCase struct {
		name           string
		plan           QueryPlan
		expectPairHash bool
		expectEmpty    bool
	}
	cases := []queryCase{
		{
			name: "ModeA_Q08_SingleInt64Key_NoSiblings",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "k", Desc: false}},
			},
			expectPairHash: true,
		},
		{
			name: "ModeA_Q09_SingleInt64Key_3Siblings",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "sa", Op: AggSum, Expr: Field("MetricA")},
						{Name: "ab", Op: AggAvg, Expr: Field("MetricB")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "k", Desc: false}},
			},
			expectPairHash: true,
		},
		{
			name: "ModeA_NullableKeyAndVal_Filtered",
			plan: QueryPlan{
				Filter: Lt(Field("Tag"), Lit(Int64Value(7))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("NullUserID")},
						{Name: "c", Op: AggCountStar},
						{Name: "sa", Op: AggSum, Expr: Field("MetricA")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "k", Desc: false}},
			},
			expectPairHash: true,
		},
		{
			name: "ModeB_Q11_MultiKey_WithSiblings",
			plan: QueryPlan{
				Filter: Neq(Field("MobileModel"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "r", Expr: Field("RegionID")},
						{Name: "m", Expr: Field("MobileModel")},
					},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "r", Desc: false}, {Field: "m", Desc: false}},
				Limit:   100,
			},
			expectPairHash: true,
		},
		{
			name: "ModeB_SingleKeyEqConst_HighParallelism",
			plan: QueryPlan{
				Filter: Eq(Field("Host"), Lit(StringValue("hot-00.example.com"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "h", Expr: Field("Host")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Field: "h", Desc: false}},
			},
			expectPairHash: true,
		},
		{
			name: "ModeA_SparseFilter_FewerNonEmptyPartsThanWorkers",
			plan: QueryPlan{
				Filter: And(
					Eq(Field("RegionID"), Lit(Int64Value(19))),
					Eq(Field("Tag"), Lit(Int64Value(1))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
			expectPairHash: true,
		},
		{
			name: "ModeA_EmptyFilterResult",
			plan: QueryPlan{
				Filter: Eq(Field("Tag"), Lit(Int64Value(999))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("RegionID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "k", Desc: false}},
			},
			expectPairHash: true,
			expectEmpty:    true,
		},
		{
			name: "GlobalCountDistinct_Q05_Unfiltered",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
			},
			expectPairHash: false,
		},
		{
			name: "GlobalCountDistinct_Q05_Filtered",
			plan: QueryPlan{
				Filter: Eq(Field("Tag"), Lit(Int64Value(3))),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
			},
			expectPairHash: false,
		},
	}

	type runCfg struct {
		label       string
		workers     int
		maxMem      int64
		checkBudget bool
	}
	runs := []runCfg{
		{label: "w16_default64M", workers: 16, maxMem: DefaultMaxMemoryBytes},
		{label: "w64_default64M", workers: 64, maxMem: DefaultMaxMemoryBytes},
		{label: "w64_tight8M", workers: 64, maxMem: 8 << 20, checkBudget: true},
		{label: "w192_unbounded", workers: 192, maxMem: 64 << 30},
		{label: "w192_default64M", workers: 192, maxMem: DefaultMaxMemoryBytes, checkBudget: true},
		{label: "w192_tight8M", workers: 192, maxMem: 8 << 20, checkBudget: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 64 << 30,
			})
			if err != nil {
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := refCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if tc.expectEmpty {
				if len(refRes.Rows) != 0 {
					t.Fatalf("expected empty reference result, got %d rows", len(refRes.Rows))
				}
			} else if len(refRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference result")
			}

			for _, rc := range runs {
				t.Run(rc.label, func(t *testing.T) {
					cp, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        rc.workers,
						MaxMemoryBytes: rc.maxMem,
					})
					if err != nil {
						t.Fatalf("compile: %v", err)
					}
					beforeHits := pairHashL2ExecHits.Load()
					res, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec: %v", err)
					}
					if tc.expectPairHash {
						if pairHashL2ExecHits.Load() <= beforeHits {
							t.Fatalf("expected execColumnarPairHashCountDistinct to execute (hits=%d -> %d)", beforeHits, pairHashL2ExecHits.Load())
						}
						wantParts, _, _ := choosePairL2Layout(rc.workers, rc.maxMem)
						if gotParts := int(pairHashL2LastNumParts.Load()); gotParts != wantParts {
							t.Fatalf("pairHashL2LastNumParts=%d, want %d", gotParts, wantParts)
						}
					}
					if rc.checkBudget && res.Stats.MemoryBytesUsed > rc.maxMem {
						t.Fatalf("MemoryBytesUsed=%d exceeds MaxMemoryBytes=%d", res.Stats.MemoryBytesUsed, rc.maxMem)
					}
					assertRowsEqual(t, rc.label, res.Rows, refRes.Rows)
				})
			}
		})
	}
}
