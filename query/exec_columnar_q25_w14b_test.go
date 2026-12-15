package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildFlatDictForTest(entries []string) ([]byte, []uint32) {
	var arena []byte
	offsets := make([]uint32, len(entries)+1)
	for i, s := range entries {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(entries)] = uint32(len(arena))
	return arena, offsets
}

func TestW14BSortedDictBinarySearchHelpers(t *testing.T) {
	t.Run("LowerUpperAndEqualRange_DuplicatesAndBoundaries", func(t *testing.T) {
		dicts := [][]string{
			{},
			{""},
			{"a"},
			{"a", "a", "a"},
			{"", "", "a", "b", "b", "b", "c", "z", "z"},
			{"alpha", "beta", "gamma", "omega"},
		}
		probes := []string{"", "\x00", "a", "aa", "alpha", "b", "bb", "beta", "c", "d", "gamma", "m", "omega", "z", "zz", "\xff"}

		for di, entries := range dicts {
			arena, offs := buildFlatDictForTest(entries)
			n := len(entries)
			for _, target := range probes {
				// Reference lower bound: first idx with entries[idx] >= target.
				wantLo := n
				for i, s := range entries {
					if s >= target {
						wantLo = i
						break
					}
				}
				if got := sortedDictLowerBoundString(arena, offs, n, target); got != wantLo {
					t.Fatalf("dict[%d]=%q target=%q: lowerBound=%d want %d", di, entries, target, got, wantLo)
				}

				// Reference upper bound: first idx with entries[idx] > target.
				wantHi := n
				for i, s := range entries {
					if s > target {
						wantHi = i
						break
					}
				}
				if got := sortedDictUpperBoundString(arena, offs, n, target); got != wantHi {
					t.Fatalf("dict[%d]=%q target=%q: upperBound=%d want %d", di, entries, target, got, wantHi)
				}

				// Test sortedDictEqualRangeBytes over every subrange [lo, hi].
				tb := []byte(target)
				for lo := 0; lo <= n; lo++ {
					for hi := lo; hi <= n; hi++ {
						wantEqLo, wantEqHi := lo, lo
						for i := lo; i < hi; i++ {
							if entries[i] == target {
								wantEqLo = i
								wantEqHi = i + 1
								for wantEqHi < hi && entries[wantEqHi] == target {
									wantEqHi++
								}
								break
							}
						}
						gotLo, gotHi := sortedDictEqualRangeBytes(arena, offs, lo, hi, tb)
						if gotLo != wantEqLo || gotHi != wantEqHi {
							t.Fatalf("dict[%d]=%q [%d,%d) target=%q: equalRange=(%d,%d) want (%d,%d)",
								di, entries, lo, hi, target, gotLo, gotHi, wantEqLo, wantEqHi)
						}
					}
				}
			}
		}
	})

	t.Run("SelectExtremeWindow_Exhaustive", func(t *testing.T) {
		for _, desc := range []bool{false, true} {
			for rangeLo := 0; rangeLo <= 3; rangeLo++ {
				for rangeHi := rangeLo; rangeHi <= 12; rangeHi++ {
					for skipLo := rangeLo; skipLo <= rangeHi; skipLo++ {
						for skipHi := skipLo; skipHi <= rangeHi; skipHi++ {
							// Build reference matching codes in best-first order.
							var all []int
							if desc {
								for c := rangeHi - 1; c >= skipHi; c-- {
									all = append(all, c)
								}
								for c := skipLo - 1; c >= rangeLo; c-- {
									all = append(all, c)
								}
							} else {
								for c := rangeLo; c < skipLo; c++ {
									all = append(all, c)
								}
								for c := skipHi; c < rangeHi; c++ {
									all = append(all, c)
								}
							}

							for _, window := range []int{1, 2, 3, 4, 5, 8, 12, 20} {
								aS, aE, bS, bE, coversAll := sortedDictSelectExtremeWindow(
									rangeLo, rangeHi, skipLo, skipHi, window, desc,
								)
								var got []int
								if desc {
									for c := bE - 1; c >= bS; c-- {
										got = append(got, c)
									}
									for c := aE - 1; c >= aS; c-- {
										got = append(got, c)
									}
								} else {
									for c := aS; c < aE; c++ {
										got = append(got, c)
									}
									for c := bS; c < bE; c++ {
										got = append(got, c)
									}
								}
								wantLen := len(all)
								if wantLen > window {
									wantLen = window
								}
								want := all[:wantLen]
								wantCovers := wantLen == len(all)
								if !slices.Equal(got, want) || coversAll != wantCovers {
									t.Fatalf("desc=%v range=[%d,%d) skip=[%d,%d) win=%d: got=%v covers=%v want=%v covers=%v (a=[%d,%d) b=[%d,%d))",
										desc, rangeLo, rangeHi, skipLo, skipHi, window,
										got, coversAll, want, wantCovers, aS, aE, bS, bE)
								}
							}
						}
					}
				}
			}
		}
	})
}

func TestW14BDictStringTopK_ParityMatrix(t *testing.T) {
	ctx := context.Background()
	// 6 parts x 16,384 rows (2 granules/part), 4,000 unique strings/part with
	// overlapping ranges, ties, empty strings, and nullable/missing fields.
	fx := buildW14TopNFixture(t, 6, 16384, 4000, true, false)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	assertParityAllModes := func(name string, plan QueryPlan, opts QueryOptions) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			cpCol, err := Compile(fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}

			strictKind := !opts.SkipOrderByDocIDTieBreak
			checkID := !opts.OmitRowID

			// 1. W14B (sorted dict binary search + extreme-window fast path), cold + warm.
			dictStringTopKDisableW14.Store(false)
			dictStringTopKDisableSortedDict.Store(false)
			gotCold, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col W14B cold: %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14B_cold_vs_row", gotCold.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			gotWarm, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col W14B warm: %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14B_warm_vs_row", gotWarm.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			// 2. W14 (sorted dict fast path disabled — exercises unsorted-dict parity).
			// Both W14B and W14 run through tryExecColumnarDictStringTopK, so exact
			// Null vs Missing kind ordering must match even when SkipOrderByDocIDTieBreak=true.
			dictStringTopKDisableSortedDict.Store(true)
			gotW14, err := cpCol.Execute(ctx)
			dictStringTopKDisableSortedDict.Store(false)
			if err != nil {
				t.Fatalf("exec col W14: %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14B_vs_W14", gotCold.Rows, gotW14.Rows, opts.NullSemantics, true, checkID)

			// 3. Pre-W14 legacy path.
			dictStringTopKDisableW14.Store(true)
			gotLegacy, err := cpCol.Execute(ctx)
			dictStringTopKDisableW14.Store(false)
			if err != nil {
				t.Fatalf("exec col legacy: %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14B_vs_legacy", gotCold.Rows, gotLegacy.Rows, opts.NullSemantics, true, checkID)
		})
	}

	// Probe actual distinct strings near the top (DESC) and bottom (ASC) so we
	// test single-neq exclusion at rank #1 (extreme end) AND rank #3 (strictly
	// inside the extreme window, forcing the 2-segment split window).
	probeTopStrings := func(desc bool) (rank1, rank3 string) {
		p := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Limit:       500,
		}
		cp, err := Compile(fx.colCol, fx.mgr, p, baseOpts)
		if err != nil {
			t.Fatalf("compile probe desc=%v: %v", desc, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec probe desc=%v: %v", desc, err)
		}
		var uniq []string
		for _, r := range res.Rows {
			s := r.Values[0].AsString()
			if len(uniq) == 0 || uniq[len(uniq)-1] != s {
				uniq = append(uniq, s)
			}
			if len(uniq) >= 4 {
				break
			}
		}
		if len(uniq) < 4 {
			t.Fatalf("expected >= 4 distinct phrases for desc=%v, got %d", desc, len(uniq))
		}
		return uniq[0], uniq[2]
	}
	descRank1, descRank3 := probeTopStrings(true)
	ascRank1, ascRank3 := probeTopStrings(false)

	// 1. Q25 exact shape (search_phrase <> '') DESC and ASC, with and without OFFSET.
	for _, desc := range []bool{true, false} {
		for _, off := range []int{0, 5, 40} {
			assertParityAllModes(fmt.Sprintf("Q25_NeqEmpty_desc=%v_off=%d", desc, off), QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
				PostProject: w14Proj("search_phrase"),
				Offset:      off,
				Limit:       10,
			}, baseOpts)
		}
	}

	// 2. Unfiltered DESC & ASC (hits extreme-window with cp.filterExpr == nil).
	for _, desc := range []bool{true, false} {
		assertParityAllModes(fmt.Sprintf("Unfiltered_desc=%v", desc), QueryPlan{
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      3,
			Limit:       15,
		}, baseOpts)
	}

	// 3. Single-neq excluding rank #1 (extreme end), rank #3 (2-segment split inside
	// extreme window), and an absent literal, for both DESC and ASC.
	for _, tc := range []struct {
		name string
		lit  string
		desc bool
	}{
		{"NeqRank1_DESC", descRank1, true},
		{"NeqRank3_SplitWindow_DESC", descRank3, true},
		{"NeqAbsent_DESC", "zzz_definitely_absent_literal", true},
		{"NeqRank1_ASC", ascRank1, false},
		{"NeqRank3_SplitWindow_ASC", ascRank3, false},
		{"NeqAbsent_ASC", "000_definitely_absent_literal", false},
	} {
		assertParityAllModes(tc.name, QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(tc.lit))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: tc.desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      0,
			Limit:       12,
		}, baseOpts)
	}

	// 4. Medium topKCap (> 64, exercises workerWinCounts reuse) and large topKCap
	// (> 1024, bypasses extreme-window and exercises sorted binary search + early break).
	for _, tc := range []struct {
		name   string
		offset int
		limit  int
		desc   bool
	}{
		{"MediumCap100_DESC", 20, 80, true},
		{"MediumCap100_ASC", 20, 80, false},
		{"LargeCap1200_DESC", 100, 1100, true},
		{"LargeCap1200_ASC", 100, 1100, false},
		{"OffsetPastEnd_DESC", 50000, 10, true},
	} {
		assertParityAllModes(tc.name, QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: tc.desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      tc.offset,
			Limit:       tc.limit,
		}, baseOpts)
	}

	// 5. Nullable + Missing column across SQL and Mongo semantics, NULLS FIRST/LAST,
	// ASC/DESC, unfiltered and filtered (`<> ''`).
	for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
		for _, desc := range []bool{false, true} {
			for _, nullsLast := range []bool{false, true} {
				opts := baseOpts
				opts.NullSemantics = sem
				assertParityAllModes(fmt.Sprintf("NullableUnfiltered_sem=%d_desc=%v_nullsLast=%v", sem, desc, nullsLast), QueryPlan{
					OrderBy:     []OrderBySpec{{Field: "opt_phrase", Desc: desc, NullsLast: nullsLast}},
					PostProject: w14Proj("opt_phrase"),
					Offset:      2,
					Limit:       12,
				}, opts)
				assertParityAllModes(fmt.Sprintf("NullableNeqEmpty_sem=%d_desc=%v_nullsLast=%v", sem, desc, nullsLast), QueryPlan{
					Filter:      Neq(Field("opt_phrase"), Lit(StringValue(""))),
					OrderBy:     []OrderBySpec{{Field: "opt_phrase", Desc: desc, NullsLast: nullsLast}},
					PostProject: w14Proj("opt_phrase"),
					Offset:      2,
					Limit:       12,
				}, opts)
				// Also verify strict Null vs Missing kind parity when DocID tie-breaking is enabled.
				if !nullsLast {
					strictOpts := opts
					strictOpts.SkipOrderByDocIDTieBreak = false
					assertParityAllModes(fmt.Sprintf("NullableUnfiltered_StrictKind_sem=%d_desc=%v", sem, desc), QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "opt_phrase", Desc: desc, NullsLast: false}},
						PostProject: w14Proj("opt_phrase"),
						Offset:      2,
						Limit:       12,
					}, strictOpts)
				}
			}
		}
	}

	// 6. Arbitrary filters: LIKE (matching & zero-match), range, IN, compound AND,
	// and non-fast general expression (OR) — ASC & DESC.
	for _, desc := range []bool{true, false} {
		assertParityAllModes(fmt.Sprintf("LikeGoogle_desc=%v", desc), QueryPlan{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: desc}},
			PostProject: w14Proj("url"),
			Offset:      2,
			Limit:       12,
		}, baseOpts)
		assertParityAllModes(fmt.Sprintf("LikeNoMatch_desc=%v", desc), QueryPlan{
			Filter:      Like(Field("url"), "%definitely_no_such_substring_xyz%"),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: desc}},
			PostProject: w14Proj("url"),
			Limit:       10,
		}, baseOpts)
		assertParityAllModes(fmt.Sprintf("CompoundLikeAndNeq_desc=%v", desc), QueryPlan{
			Filter: And(
				Like(Field("url"), "%news%"),
				Neq(Field("url"), Lit(StringValue(""))),
			),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: desc}},
			PostProject: w14Proj("url"),
			Offset:      1,
			Limit:       10,
		}, baseOpts)
		assertParityAllModes(fmt.Sprintf("GeneralOrExpr_desc=%v", desc), QueryPlan{
			Filter: Or(
				Like(Field("search_phrase"), "a_phrase_%"),
				Like(Field("search_phrase"), "z_phrase_%"),
			),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      2,
			Limit:       10,
		}, baseOpts)
	}
}

func TestW14BDictStringTopK_VisibleDeletesAndBlockCacheDisabled(t *testing.T) {
	ctx := context.Background()
	// allowMutations=true so Delete/Update produce Visible != nil bitmaps.
	fx := buildW14TopNFixture(t, 4, 8192, 1500, true, true)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	// Delete the top-20 largest AND bottom-20 non-empty strings so the extreme
	// dictionary entries in the sorted dicts have 0 visible rows!
	findDocIDsForTopPhrases := func(desc bool) [][]byte {
		opts := baseOpts
		opts.OmitRowID = false
		opts.SkipOrderByDocIDTieBreak = false
		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Limit:       60,
		}
		cp, err := Compile(fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile find ids: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec find ids: %v", err)
		}
		ids := make([][]byte, 0, len(res.Rows))
		for _, r := range res.Rows {
			ids = append(ids, slices.Clone(r.ID))
		}
		return ids
	}

	seenDelete := make(map[string]struct{}, 120)
	var toDelete [][]byte
	for _, id := range append(findDocIDsForTopPhrases(true), findDocIDsForTopPhrases(false)...) {
		if _, dup := seenDelete[string(id)]; dup {
			continue
		}
		seenDelete[string(id)] = struct{}{}
		toDelete = append(toDelete, id)
	}
	for _, id := range toDelete {
		if err := fx.rowCol.Delete(id); err != nil {
			t.Fatalf("rowCol.Delete(%q): %v", id, err)
		}
		if err := fx.colCol.Delete(id); err != nil {
			t.Fatalf("colCol.Delete(%q): %v", id, err)
		}
	}

	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "VisibleDeletes_NeqEmpty_DESC",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
				PostProject: w14Proj("search_phrase"),
				Offset:      2,
				Limit:       15,
			},
		},
		{
			name: "VisibleDeletes_NeqEmpty_ASC",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: false}},
				PostProject: w14Proj("search_phrase"),
				Offset:      2,
				Limit:       15,
			},
		},
		{
			name: "VisibleDeletes_Unfiltered_DESC",
			plan: QueryPlan{
				OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
				PostProject: w14Proj("search_phrase"),
				Limit:       15,
			},
		},
		{
			name: "VisibleDeletes_Nullable_NullsFirst_ASC",
			plan: QueryPlan{
				OrderBy:     []OrderBySpec{{Field: "opt_phrase", Desc: false, NullsLast: false}},
				PostProject: w14Proj("opt_phrase"),
				Offset:      1,
				Limit:       15,
			},
		},
		{
			name: "VisibleDeletes_Like_DESC",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "url", Desc: true}},
				PostProject: w14Proj("url"),
				Limit:       15,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, baseOpts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			cpCol, err := Compile(fx.colCol, fx.mgr, tc.plan, baseOpts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			dictStringTopKDisableW14.Store(false)
			dictStringTopKDisableSortedDict.Store(false)
			gotRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			w14AssertRowsEqualSem(t, tc.name, gotRes.Rows, wantRes.Rows, baseOpts.NullSemantics, !baseOpts.SkipOrderByDocIDTieBreak, false)
		})
	}

	// Subprocess check with TREEDB_COLUMN_BLOCK_CACHE_MB=0 (uncached decode path).
	t.Run("BlockCacheDisabled_Subprocess", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestW14BDictStringTopK_BlockCacheDisabledSubprocess$")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_W14B_RUN_SUBPROCESS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("block-cache-disabled subprocess failed: %v\n%s", err, string(out))
		}
	})
}

func TestW14BDictStringTopK_BlockCacheDisabledSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_W14B_RUN_SUBPROCESS") != "1" {
		t.Skip("helper subprocess test invoked by TestW14BDictStringTopK_VisibleDeletesAndBlockCacheDisabled")
	}
	ctx := context.Background()
	fx := buildW14TopNFixture(t, 4, 16384, 2000, true, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	for _, desc := range []bool{true, false} {
		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      3,
			Limit:       12,
		}
		cpRow, err := Compile(fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		want, err := cpRow.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}
		cpCol, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		got, err := cpCol.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col: %v", err)
		}
		w14AssertRowsEqual(t, fmt.Sprintf("uncached_desc=%v", desc), got.Rows, want.Rows)
	}
}

func TestW14BDictStringTopK_ConcurrentRaceAndLimits(t *testing.T) {
	ctx := context.Background()
	fx := buildW14TopNFixture(t, 6, 8192, 2000, true, false)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	plans := []QueryPlan{
		{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
			PostProject: w14Proj("search_phrase"),
			Limit:       10,
		},
		{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: false}},
			PostProject: w14Proj("search_phrase"),
			Offset:      5,
			Limit:       10,
		},
		{
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
			PostProject: w14Proj("search_phrase"),
			Limit:       10,
		},
		{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: true}},
			PostProject: w14Proj("url"),
			Limit:       10,
		},
	}

	wants := make([][]Row, len(plans))
	compiled := make([]*CompiledPlan, len(plans))
	for i, p := range plans {
		cpRow, err := Compile(fx.rowCol, fx.mgr, p, baseOpts)
		if err != nil {
			t.Fatalf("compile row %d: %v", i, err)
		}
		res, err := cpRow.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row %d: %v", i, err)
		}
		wants[i] = res.Rows
		cpCol, err := Compile(fx.colCol, fx.mgr, p, baseOpts)
		if err != nil {
			t.Fatalf("compile col %d: %v", i, err)
		}
		compiled[i] = cpCol
	}

	// Concurrent execution under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < 4; iter++ {
				idx := (gid + iter) % len(compiled)
				res, err := compiled[idx].Execute(ctx)
				if err != nil {
					errCh <- fmt.Errorf("goroutine %d plan %d: %w", gid, idx, err)
					return
				}
				if len(res.Rows) != len(wants[idx]) {
					errCh <- fmt.Errorf("goroutine %d plan %d: rows=%d want=%d", gid, idx, len(res.Rows), len(wants[idx]))
					return
				}
				for r := range wants[idx] {
					if res.Rows[r].Values[0].AsString() != wants[idx][r].Values[0].AsString() {
						errCh <- fmt.Errorf("goroutine %d plan %d row %d: got=%q want=%q",
							gid, idx, r, res.Rows[r].Values[0].AsString(), wants[idx][r].Values[0].AsString())
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// MaxScanDocs & MaxMemoryBytes limits.
	t.Run("MaxScanDocs", func(t *testing.T) {
		opts := baseOpts
		opts.MaxScanDocs = 100
		cp, err := Compile(fx.colCol, fx.mgr, plans[0], opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})
	t.Run("MaxMemoryBytes", func(t *testing.T) {
		opts := baseOpts
		opts.MaxMemoryBytes = 128
		p := plans[0]
		p.Limit = 50
		cp, err := Compile(fx.colCol, fx.mgr, p, opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
	})
}

func TestW14BDictStringTopK_SmallDictAndZeroMatchEdgeCases(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		values []string
		neqLit string
	}{
		{"SingleValExcludedToZero", []string{"only"}, "only"},
		{"TwoValsNeqEmpty", []string{"", "alpha"}, ""},
		{"FourValsNeqMid", []string{"a", "b", "c", "d"}, "b"},
		{"FiveValsCoversAll", []string{"", "a", "b", "c", "d", "e"}, ""},
		{"AllEmpty", []string{""}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = cleanup() }()
			mgr := collections.NewCollectionManager(d)

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "row"}); err != nil {
				t.Fatalf("create row: %v", err)
			}
			rowCol, err := mgr.OpenCollection("row")
			if err != nil {
				t.Fatalf("open row: %v", err)
			}
			colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
				DocumentFormat: collections.DocumentFormatJSON,
				Columns: []collections.ColumnStoreColumn{
					{Name: "s", Path: "s", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
				},
				RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
				ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
				OmitPrimaryKeyIndex: true,
			})
			if err != nil {
				t.Fatalf("opts: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "col", Options: colOpts}); err != nil {
				t.Fatalf("create col: %v", err)
			}
			colCol, err := mgr.OpenCollection("col")
			if err != nil {
				t.Fatalf("open col: %v", err)
			}

			for p := 0; p < 3; p++ {
				n := 64
				ids := make([][]byte, n)
				docs := make([][]byte, n)
				for i := 0; i < n; i++ {
					ids[i] = []byte(fmt.Sprintf("p%d-r%03d", p, i))
					b, _ := json.Marshal(map[string]any{"s": tc.values[i%len(tc.values)]})
					docs[i] = b
				}
				if _, err := rowCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("row insert: %v", err)
				}
				if _, err := colCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("col insert: %v", err)
				}
			}

			opts := QueryOptions{
				NullSemantics:            NullSemanticsSQL,
				Workers:                  2,
				OmitRowID:                true,
				SkipOrderByDocIDTieBreak: true,
			}
			for _, desc := range []bool{false, true} {
				for _, filtered := range []bool{false, true} {
					plan := QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "s", Desc: desc}},
						PostProject: w14Proj("s"),
						Offset:      2,
						Limit:       10,
					}
					if filtered {
						plan.Filter = Neq(Field("s"), Lit(StringValue(tc.neqLit)))
					}
					cpRow, err := Compile(rowCol, mgr, plan, opts)
					if err != nil {
						t.Fatalf("compile row: %v", err)
					}
					want, err := cpRow.Execute(ctx)
					if err != nil {
						t.Fatalf("exec row: %v", err)
					}
					cpCol, err := Compile(colCol, mgr, plan, opts)
					if err != nil {
						t.Fatalf("compile col: %v", err)
					}
					dictStringTopKDisableW14.Store(false)
					dictStringTopKDisableSortedDict.Store(false)
					got, err := cpCol.Execute(ctx)
					if err != nil {
						t.Fatalf("exec col: %v", err)
					}
					w14AssertRowsEqual(t, fmt.Sprintf("%s/desc=%v/filtered=%v", tc.name, desc, filtered), got.Rows, want.Rows)
				}
			}
		})
	}
}

// TestW14BDictStringTopK_SmallSortedDictNullableNullsLast regresses the
// unbounded (boundCur == nil) small-dictionary (<= 4 entries or 0 matching
// entries) early-return paths with NULLS LAST, ensuring trailing NULL and
// Missing rows are preserved for OFFSET/LIMIT when non-null rows < topKCap,
// and verifying exact NULL vs Missing kind counts independently of
// SkipOrderByDocIDTieBreak.
func TestW14BDictStringTopK_SmallSortedDictNullableNullsLast(t *testing.T) {
	ctx := context.Background()

	type rowSpec struct {
		present bool
		isNull  bool
		val     string
	}
	fixtures := []struct {
		name string
		rows []rowSpec
	}{
		{
			name: "AB_TwoNulls",
			rows: []rowSpec{
				{present: true, val: "a"},
				{present: true, val: "b"},
				{present: true, isNull: true},
				{present: true, isNull: true},
			},
		},
		{
			name: "AB_NullAndMissing",
			rows: []rowSpec{
				{present: true, val: "a"},
				{present: true, isNull: true},
				{present: false}, // Missing
				{present: true, val: "b"},
				{present: true, isNull: true},
				{present: false}, // Missing
			},
		},
		{
			name: "SingleVal_NullAndMissing_ZeroNonNullAfterNeq",
			rows: []rowSpec{
				{present: true, val: "a"},
				{present: true, isNull: true},
				{present: false}, // Missing
				{present: true, isNull: true},
			},
		},
	}

	countNullMissingKinds := func(rows []Row) (nulls, missings int) {
		for _, r := range rows {
			if len(r.Values) == 0 {
				continue
			}
			switch r.Values[0].Kind {
			case KindNull:
				nulls++
			case KindMissing:
				missings++
			}
		}
		return nulls, missings
	}

	for _, fxSpec := range fixtures {
		t.Run(fxSpec.name, func(t *testing.T) {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = cleanup() }()
			mgr := collections.NewCollectionManager(d)

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "row"}); err != nil {
				t.Fatalf("create row: %v", err)
			}
			rowCol, err := mgr.OpenCollection("row")
			if err != nil {
				t.Fatalf("open row: %v", err)
			}
			colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
				DocumentFormat: collections.DocumentFormatJSON,
				Columns: []collections.ColumnStoreColumn{
					{Name: "s", Path: "s", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
				},
				RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
				ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
				OmitPrimaryKeyIndex: true,
			})
			if err != nil {
				t.Fatalf("opts: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "col", Options: colOpts}); err != nil {
				t.Fatalf("create col: %v", err)
			}
			colCol, err := mgr.OpenCollection("col")
			if err != nil {
				t.Fatalf("open col: %v", err)
			}

			ids := make([][]byte, len(fxSpec.rows))
			docs := make([][]byte, len(fxSpec.rows))
			for i, rs := range fxSpec.rows {
				ids[i] = []byte(fmt.Sprintf("doc-%02d", i))
				doc := map[string]any{}
				if rs.present {
					if rs.isNull {
						doc["s"] = nil
					} else {
						doc["s"] = rs.val
					}
				}
				b, _ := json.Marshal(doc)
				docs[i] = b
			}
			if _, err := rowCol.InsertBatch(ids, docs); err != nil {
				t.Fatalf("row insert: %v", err)
			}
			if _, err := colCol.InsertBatch(ids, docs); err != nil {
				t.Fatalf("col insert: %v", err)
			}

			plans := []struct {
				name       string
				plan       QueryPlan
				fullWindow bool
			}{
				{
					name: "ASC_NullsLast_Off2_Lim2",
					plan: QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "s", Desc: false, NullsLast: true}},
						PostProject: w14Proj("s"),
						Offset:      2,
						Limit:       2,
					},
				},
				{
					name: "DESC_NullsLast_Off2_Lim2",
					plan: QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "s", Desc: true, NullsLast: true}},
						PostProject: w14Proj("s"),
						Offset:      2,
						Limit:       2,
					},
				},
				{
					name:       "ASC_NullsLast_FullWindow",
					fullWindow: true,
					plan: QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "s", Desc: false, NullsLast: true}},
						PostProject: w14Proj("s"),
						Offset:      0,
						Limit:       10,
					},
				},
				{
					name:       "ASC_NullsFirst_FullWindow",
					fullWindow: true,
					plan: QueryPlan{
						OrderBy:     []OrderBySpec{{Field: "s", Desc: false, NullsLast: false}},
						PostProject: w14Proj("s"),
						Offset:      0,
						Limit:       10,
					},
				},
				{
					name:       "NeqA_ASC_NullsLast_FullWindow",
					fullWindow: true,
					plan: QueryPlan{
						Filter:      Neq(Field("s"), Lit(StringValue("a"))),
						OrderBy:     []OrderBySpec{{Field: "s", Desc: false, NullsLast: true}},
						PostProject: w14Proj("s"),
						Offset:      0,
						Limit:       10,
					},
				},
				{
					name: "NeqA_ASC_NullsLast_Off1_Lim2",
					plan: QueryPlan{
						Filter:      Neq(Field("s"), Lit(StringValue("a"))),
						OrderBy:     []OrderBySpec{{Field: "s", Desc: false, NullsLast: true}},
						PostProject: w14Proj("s"),
						Offset:      1,
						Limit:       2,
					},
				},
			}

			for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
				for _, skipTieBreak := range []bool{true, false} {
					opts := QueryOptions{
						NullSemantics:            sem,
						Workers:                  2,
						OmitRowID:                true,
						SkipOrderByDocIDTieBreak: skipTieBreak,
					}
					for _, pc := range plans {
						label := fmt.Sprintf("%s/sem=%d/skipTie=%v", pc.name, sem, skipTieBreak)
						cpRow, err := Compile(rowCol, mgr, pc.plan, opts)
						if err != nil {
							t.Fatalf("%s compile row: %v", label, err)
						}
						want, err := cpRow.Execute(ctx)
						if err != nil {
							t.Fatalf("%s exec row: %v", label, err)
						}
						cpCol, err := Compile(colCol, mgr, pc.plan, opts)
						if err != nil {
							t.Fatalf("%s compile col: %v", label, err)
						}
						dictStringTopKDisableW14.Store(false)
						dictStringTopKDisableSortedDict.Store(false)
						got, err := cpCol.Execute(ctx)
						if err != nil {
							t.Fatalf("%s exec col: %v", label, err)
						}
						w14AssertRowsEqualSem(t, label, got.Rows, want.Rows, sem, !skipTieBreak, false)
						if pc.fullWindow {
							gotNulls, gotMissings := countNullMissingKinds(got.Rows)
							wantNulls, wantMissings := countNullMissingKinds(want.Rows)
							if gotNulls != wantNulls || gotMissings != wantMissings {
								t.Fatalf("%s kind counts mismatch: got (null=%d,missing=%d) want (null=%d,missing=%d)",
									label, gotNulls, gotMissings, wantNulls, wantMissings)
							}
						}
					}
				}
			}
		})
	}
}

// buildW14BQ25BenchmarkFixture builds a compact single-column columnar
// collection tailored to ClickBench Q25 (`SELECT search_phrase FROM hits WHERE
// search_phrase <> ” ORDER BY search_phrase DESC LIMIT 10`):
//   - numParts parts, each with dictSize unique sorted dictionary entries
//   - every part shares an overlapping upper/lower boundary so part-level zone
//     pruning cannot trivially drop parts 1..N-1, directly exercising per-part
//     dictionary search and first-part bound establishment.
func buildW14BQ25BenchmarkFixture(tb testing.TB, numParts, rowsPerPart, dictSize int) (*collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() { _ = cleanup() }
	mgr := collections.NewCollectionManager(d)

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns: []collections.ColumnStoreColumn{
			{
				Name:       "search_phrase",
				Path:       "search_phrase",
				ValueType:  collections.ColumnStoreValueString,
				Dictionary: true,
				Owner:      collections.TypedStorageOwnerColumnPart,
			},
		},
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		done()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14b_q25", Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w14b_q25")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection: %v", err)
	}

	var buf bytes.Buffer
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	for p := 0; p < numParts; p++ {
		for i := 0; i < rowsPerPart; i++ {
			var phrase string
			switch {
			case i < 2:
				// Shared top/bottom extremes across every part so part-level zone
				// metadata overlaps the Top-10 cutoff (just like ClickBench Q25)
				// and parts 1..N-1 genuinely exercise per-part dict search.
				phrase = "z_overlap_max"
			case i < 4:
				phrase = "0_overlap_min"
			case i < 16:
				if i%2 == 0 {
					phrase = fmt.Sprintf("z_overlap_%02d_p%02d", i/2, p%4)
				} else {
					phrase = fmt.Sprintf("0_overlap_%02d_p%02d", i/2, p%4)
				}
			case i%10 == 0:
				phrase = ""
			default:
				u := i % dictSize
				lead := byte('a' + (u % 25)) // 'a'..'y'
				phrase = fmt.Sprintf("%c_phrase_%06d_p%02d", lead, u, p)
			}
			buf.Reset()
			buf.WriteString(`{"search_phrase":`)
			jb, _ := json.Marshal(phrase)
			buf.Write(jb)
			buf.WriteByte('}')
			ids[i] = []byte(fmt.Sprintf("p%03d-r%06d", p, i))
			docs[i] = slices.Clone(buf.Bytes())
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return mgr, col, done
}

func BenchmarkW14B_DictStringTopK_Q25Shape_BeforeAfter(b *testing.B) {
	ctx := context.Background()
	// 16 parts x 56,000 rows (~50,000 unique dictionary entries/part = ~800k
	// total dictionary entries across overlapping parts).
	mgr, col, cleanup := buildW14BQ25BenchmarkFixture(b, 16, 56000, 56000)
	defer cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	for _, dir := range []struct {
		name string
		desc bool
	}{
		{"Q25_DESC", true},
		{"Q25_ASC", false},
	} {
		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: dir.desc}},
			PostProject: w14Proj("search_phrase"),
			Limit:       10,
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			b.Fatalf("Compile(%s): %v", dir.name, err)
		}

		for _, mode := range []struct {
			name              string
			disableSortedDict bool
		}{
			{"Before_W14_LinearDictScan", true},
			{"After_W14B_SortedBinarySearchWindow", false},
		} {
			b.Run(dir.name+"/"+mode.name, func(b *testing.B) {
				dictStringTopKDisableW14.Store(false)
				dictStringTopKDisableSortedDict.Store(mode.disableSortedDict)
				defer dictStringTopKDisableSortedDict.Store(false)

				// Warm caches and verify result count.
				res, err := cp.Execute(ctx)
				if err != nil || len(res.Rows) != 10 {
					b.Fatalf("warm exec: err=%v rows=%d", err, len(res.Rows))
				}
				b.ResetTimer()
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil || len(res.Rows) != 10 {
						b.Fatalf("exec: err=%v rows=%d", err, len(res.Rows))
					}
				}
			})
		}
	}
}
