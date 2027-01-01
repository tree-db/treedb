package query

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestArenaGroupTableCountDistinct_RealisticBudgetAndFailClosed(t *testing.T) {
	t.Run("accounts_map_init_entries_and_slice_doubling", func(t *testing.T) {
		aggSpecs := []compiledAggSpec{{op: AggCountDistinct}}
		tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer tbl.releaseMemory()

		idx, err := tbl.findOrCreateGroup([]Value{Int64Value(1)})
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		st := &tbl.aggs[idx]
		st.op = AggCountDistinct

		baseExtra := tbl.extraBytes
		const n = 2000
		for i := 0; i < n; i++ {
			if err := tbl.updateAggState(st, Int64Value(int64(i))); err != nil {
				t.Fatalf("updateAggState(%d): %v", i, err)
			}
		}
		if st.count != n {
			t.Fatalf("count=%d want %d", st.count, n)
		}

		// Re-inserting duplicates must not change distinct count or extraBytes.
		extraBeforeDups := tbl.extraBytes
		for i := 0; i < n; i++ {
			if err := tbl.updateAggState(st, Int64Value(int64(i))); err != nil {
				t.Fatalf("duplicate updateAggState(%d): %v", i, err)
			}
		}
		if st.count != n {
			t.Fatalf("duplicate count=%d want %d", st.count, n)
		}
		if tbl.extraBytes != extraBeforeDups {
			t.Fatalf("duplicate inserts changed extraBytes: before=%d after=%d", extraBeforeDups, tbl.extraBytes)
		}

		charged := tbl.extraBytes - baseExtra
		oldUnderCount := int64(n) * (valueElemSize + 32)
		if charged < (oldUnderCount*18)/10 {
			t.Fatalf("charged=%d should be >= 1.8x old under-count %d (map + slice doubling overhead)",
				charged, oldUnderCount)
		}
		ex := &tbl.aggExtras[st.extraIdx]
		wantMin := distinctElemHashInitBytes + int64(n)*distinctElemHashEntryBytes + int64(cap(ex.elems))*valueElemSize
		if charged < wantMin {
			t.Fatalf("charged=%d < expected minimum %d (cap=%d)", charged, wantMin, cap(ex.elems))
		}
	})

	t.Run("fail_closed_before_map_init_and_slice_overrun", func(t *testing.T) {
		aggSpecs := []compiledAggSpec{{op: AggCountDistinct}}
		// Allow table creation + group entry + aggExtra, then cap just below distinctElemHashInitBytes.
		tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer tbl.releaseMemory()
		idx, err := tbl.findOrCreateGroup([]Value{Int64Value(1)})
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		st := &tbl.aggs[idx]
		st.op = AggCountDistinct
		if _, err := tbl.ensureAggExtra(st); err != nil {
			t.Fatalf("ensureAggExtra: %v", err)
		}
		// Tightly cap right below distinctElemHashInitBytes so map init fails cleanly.
		tbl.maxMemBytes = tbl.memoryUsed() + distinctElemHashInitBytes - 1
		if err := tbl.updateAggState(st, Int64Value(42)); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded before map init, got %v", err)
		}
		if tbl.aggExtras[st.extraIdx].elemHash != nil {
			t.Fatal("elemHash was allocated despite checkMemory failure")
		}

		// Raise budget to fit arenas + map init + entries, then verify overrun fails cleanly.
		const smallBudget = int64(512 << 10)
		var shared atomic.Int64
		tbl2, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(smallBudget/2), NewValueArena(smallBudget/2), smallBudget, &shared)
		if err != nil {
			t.Fatalf("newArenaGroupTable2: %v", err)
		}
		defer tbl2.releaseMemory()
		idx2, err := tbl2.findOrCreateGroup([]Value{StringValue("g")})
		if err != nil {
			t.Fatalf("findOrCreateGroup2: %v", err)
		}
		st2 := &tbl2.aggs[idx2]
		st2.op = AggCountDistinct

		var hitLimit bool
		for i := 0; i < 10000; i++ {
			err := tbl2.updateAggState(st2, StringValue(fmt.Sprintf("distinct-val-%06d", i)))
			if errors.Is(err, ErrMemoryLimitExceeded) {
				hitLimit = true
				break
			}
			if err != nil {
				t.Fatalf("unexpected error at %d: %v", i, err)
			}
		}
		if !hitLimit {
			t.Fatalf("expected ErrMemoryLimitExceeded under %d byte budget after %d distinct strings", smallBudget, st2.count)
		}
		// With realistic accounting, fewer than smallBudget/200 values should fit.
		if st2.count > smallBudget/200 {
			t.Fatalf("too many distinct entries admitted (%d) under %dB budget — possible under-accounting", st2.count, smallBudget)
		}
	})

	t.Run("exact_slice_growth_retries_smaller_cap_when_doubling_exceeds_budget", func(t *testing.T) {
		aggSpecs := []compiledAggSpec{{op: AggCountDistinct}}
		tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer tbl.releaseMemory()
		idx, err := tbl.findOrCreateGroup([]Value{Int64Value(1)})
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		st := &tbl.aggs[idx]
		st.op = AggCountDistinct

		// Pre-fill a full slice of capacity 512 so the next distinct insert
		// prefers doubling to 1024 (+512 * 80 = +40960 bytes).
		for i := 0; i < 512; i++ {
			if err := tbl.updateAggState(st, Int64Value(int64(i))); err != nil {
				t.Fatalf("seed updateAggState(%d): %v", i, err)
			}
		}
		ex := &tbl.aggExtras[st.extraIdx]
		if len(ex.elems) != 512 || cap(ex.elems) != 512 {
			t.Fatalf("expected full cap 512 slice, got len=%d cap=%d", len(ex.elems), cap(ex.elems))
		}
		// Allow exactly 1 extra Value slot + 1 hash entry (far less than +512 doubling).
		tbl.maxMemBytes = tbl.memoryUsed() + valueElemSize + distinctElemHashEntryBytes
		if err := tbl.updateAggState(st, Int64Value(99999)); err != nil {
			t.Fatalf("expected tight exact +1 slice growth to succeed instead of failing doubling preflight: %v", err)
		}
		if st.count != 513 || cap(ex.elems) != 513 {
			t.Fatalf("got count=%d cap=%d, want count=513 cap=513", st.count, cap(ex.elems))
		}
	})

	t.Run("null_missing_and_add_to_set_parity", func(t *testing.T) {
		aggSpecs := []compiledAggSpec{{op: AggCountDistinct}, {op: AggAddToSet}}
		tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsMongo, NewByteArena(0), NewValueArena(0), 0, nil)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		defer tbl.releaseMemory()
		idx, err := tbl.findOrCreateGroup([]Value{StringValue("g")})
		if err != nil {
			t.Fatalf("findOrCreateGroup: %v", err)
		}
		cd := &tbl.aggs[idx*2]
		ats := &tbl.aggs[idx*2+1]
		cd.op = AggCountDistinct
		ats.op = AggAddToSet

		for _, v := range []Value{MissingValue(), NullValue(), NullValue(), Int64Value(7), Int64Value(7)} {
			if err := tbl.updateAggState(cd, v); err != nil {
				t.Fatalf("cd update: %v", err)
			}
			if err := tbl.updateAggState(ats, v); err != nil {
				t.Fatalf("ats update: %v", err)
			}
		}
		if cd.count != 1 {
			t.Fatalf("COUNT(DISTINCT) = %d, want 1", cd.count)
		}
		if ats.count != 2 {
			t.Fatalf("AddToSet = %d, want 2 (null once + 7 once)", ats.count)
		}
	})
}

func TestArenaGroupTableReserveForMergeChecked_ErrorPropagation(t *testing.T) {
	aggSpecs := []compiledAggSpec{{op: AggCountStar}, {op: AggMin}}

	// 1. Empty dst with tight budget returns ErrMemoryLimitExceeded instead of swallowing.
	var shared atomic.Int64
	tbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 8<<10, &shared)
	if err != nil {
		t.Fatalf("newArenaGroupTable: %v", err)
	}
	defer tbl.releaseMemory()
	if err := tbl.reserveForMergeChecked(5000); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("reserveForMergeChecked(5000) under 8KiB = %v, want ErrMemoryLimitExceeded", err)
	}
	// Legacy void wrapper must not panic or corrupt state.
	tbl.reserveForMerge(5000)
	if len(tbl.entries) != 0 {
		t.Fatalf("unexpected entries after failed reserveForMerge: %d", len(tbl.entries))
	}

	// 2. Sibling contention through sharedMem triggers ErrMemoryLimitExceeded.
	var contended atomic.Int64
	const budget = int64(256 << 10)
	dst, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), budget, &contended)
	if err != nil {
		t.Fatalf("newArenaGroupTable(dst): %v", err)
	}
	defer dst.releaseMemory()
	// Exhaust nearly all shared budget from a sibling table.
	contended.Add(budget - 1024)
	if err := dst.reserveForMergeChecked(2000); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("contended reserveForMergeChecked(2000) = %v, want ErrMemoryLimitExceeded", err)
	}

	// 3. Adequate budget succeeds and pre-sizes cleanly.
	var ample atomic.Int64
	okTbl, err := newArenaGroupTable(1, aggSpecs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 16<<20, &ample)
	if err != nil {
		t.Fatalf("newArenaGroupTable(okTbl): %v", err)
	}
	defer okTbl.releaseMemory()
	if err := okTbl.reserveForMergeChecked(2000); err != nil {
		t.Fatalf("ample reserveForMergeChecked(2000): %v", err)
	}
	if cap(okTbl.entries) < 2000 || cap(okTbl.aggs) < 4000 || cap(okTbl.aggExtras) < 2000 {
		t.Fatalf("unexpected caps after reserveForMergeChecked: entries=%d aggs=%d extras=%d",
			cap(okTbl.entries), cap(okTbl.aggs), cap(okTbl.aggExtras))
	}
}

func TestRadixSpillStore_LargeBudgetTriggerHeadroom(t *testing.T) {
	const GiB = int64(1 << 30)
	cases := []struct {
		maxMem  int64
		wantMax int64
	}{
		{maxMem: 1 * GiB, wantMax: 512 << 20},
		{maxMem: 2 * GiB, wantMax: (3 * GiB) / 2},
		{maxMem: 4 * GiB, wantMax: 3 * GiB},
		{maxMem: (32 * GiB) / 6, wantMax: (32*GiB)/6 - ((32*GiB)/6)/4},
		{maxMem: 64 * GiB, wantMax: 48 * GiB},
	}
	for _, tc := range cases {
		s := newRadixSpillStore(512, tc.maxMem, "")
		got := s.spillTrigger
		s.Close()
		if got > tc.wantMax {
			t.Fatalf("newRadixSpillStore(maxMem=%d).spillTrigger = %d, want <= %d (<= 75%%)",
				tc.maxMem, got, tc.wantMax)
		}
		if got < tc.maxMem/2 {
			t.Fatalf("newRadixSpillStore(maxMem=%d).spillTrigger = %d, unexpectedly below 50%%",
				tc.maxMem, got)
		}
	}
}
