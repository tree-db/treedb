package sql

import (
	"bytes"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW25_UpdateReplaceBatchSlicePool(t *testing.T) {
	t.Run("ClearsRetainedSlotsToCap", func(t *testing.T) {
		sp, s := acquireUpdateReplaceBatchSlice(64)
		if sp == nil || cap(s) < 64 {
			t.Fatalf("acquireUpdateReplaceBatchSlice(64): sp=%v cap=%d", sp, cap(s))
		}
		payload := []byte("row-id")
		for i := 0; i < cap(s); i++ {
			s = append(s, payload)
		}
		backing := s[:cap(s)]
		// Pass a shorter length to prove release clears s[:cap(s)], not just s[:len(s)].
		releaseUpdateReplaceBatchSlice(sp, s[:10])
		for i, elem := range backing {
			if elem != nil {
				t.Fatalf("backing[%d] = %q after release, want nil", i, elem)
			}
		}
	})

	t.Run("EnforcesMaxCap", func(t *testing.T) {
		sp, s := acquireUpdateReplaceBatchSlice(updateReplaceBatchSlicePoolMaxCap + 1)
		if sp != nil {
			t.Fatalf("acquireUpdateReplaceBatchSlice(>maxCap) returned pooled ptr %p, want nil", sp)
		}
		if cap(s) < updateReplaceBatchSlicePoolMaxCap+1 {
			t.Fatalf("acquireUpdateReplaceBatchSlice(>maxCap) cap=%d, want >= %d", cap(s), updateReplaceBatchSlicePoolMaxCap+1)
		}
		// Release of nil sp must be a safe no-op.
		releaseUpdateReplaceBatchSlice(sp, s)

		// If a pooled slice grows past maxCap before release, it must be dropped instead of retained.
		sp2, _ := acquireUpdateReplaceBatchSlice(128)
		if sp2 == nil {
			t.Fatalf("acquireUpdateReplaceBatchSlice(128) returned nil sp")
		}
		origBacking := (*sp2)[:cap(*sp2)]
		origBacking[0] = []byte("stale")
		grown := make([][]byte, updateReplaceBatchSlicePoolMaxCap+1)
		releaseUpdateReplaceBatchSlice(sp2, grown)
		if *sp2 != nil {
			t.Fatalf("oversized release retained *sp2 (cap=%d), want nil", cap(*sp2))
		}
		if origBacking[0] != nil {
			t.Fatalf("origBacking[0] = %q after oversized release, want nil", origBacking[0])
		}
	})

	t.Run("ZeroAllocsSteadyState", func(t *testing.T) {
		if sqlRaceEnabled {
			t.Skip("exact zero-alloc assertions are incompatible with -race instrumentation")
		}
		const n = 1024
		payload := []byte("doc-bytes")

		// Warm pool with a >=1024 capacity slice.
		sp, s := acquireUpdateReplaceBatchSlice(n)
		releaseUpdateReplaceBatchSlice(sp, s)

		allocs := testing.AllocsPerRun(50, func() {
			p, buf := acquireUpdateReplaceBatchSlice(n)
			for i := 0; i < n; i++ {
				buf = append(buf, payload)
			}
			releaseUpdateReplaceBatchSlice(p, buf)
		})
		if allocs != 0 {
			t.Fatalf("updateReplaceBatchSlicePool steady-state (n=%d) allocs=%.1f, want 0", n, allocs)
		}
	})
}

func TestW25_ExtractPointIDSetScratch(t *testing.T) {
	schema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64},
		},
	}

	t.Run("ParityWithUnpooledWrapper", func(t *testing.T) {
		list := []Expr{
			&LiteralExpr{Val: query.NullValue()},
			&LiteralExpr{Val: query.Int64Value(42)},
			&LiteralExpr{Val: query.Int64Value(-7)},
			&LiteralExpr{Val: query.Int64Value(42)},
			&LiteralExpr{Val: query.Int64Value(0)},
			&LiteralExpr{Val: query.Int64Value(1000)},
			&LiteralExpr{Val: query.Int64Value(-7)},
		}
		where := &InExpr{
			Child: &IdentExpr{Parts: []string{"id"}},
			List:  list,
		}

		want, wantOK, wantErr := extractPointIDSetPredicateForSchema(where, nil, schema, "accounts", "")
		if wantErr != nil || !wantOK {
			t.Fatalf("unpooled extract: ok=%v err=%v", wantOK, wantErr)
		}

		scratch := acquirePointIDSetScratch()
		defer releasePointIDSetScratch(scratch)
		got, gotOK, gotErr := extractPointIDSetPredicateForSchemaWithScratch(where, nil, schema, "accounts", "", scratch)
		if gotErr != nil || !gotOK {
			t.Fatalf("scratch extract: ok=%v err=%v", gotOK, gotErr)
		}
		if len(got) != len(want) {
			t.Fatalf("len(got)=%d want %d", len(got), len(want))
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("ids[%d]=%q want %q", i, got[i], want[i])
			}
			if cap(got[i]) != 16 {
				t.Fatalf("ids[%d] cap=%d want 16", i, cap(got[i]))
			}
		}
	})

	t.Run("ReleaseClearsIDsAndEnforcesCaps", func(t *testing.T) {
		s := &pointIDSetScratch{
			ids:    make([][]byte, 16, 64),
			pkSlab: make([]byte, 16*16, 64*16),
		}
		full := s.ids[:cap(s.ids)]
		for i := range full {
			full[i] = []byte("id")
		}
		releasePointIDSetScratch(s)
		for i, elem := range full {
			if elem != nil {
				t.Fatalf("ids backing[%d] = %q after release, want nil", i, elem)
			}
		}
		if len(s.ids) != 0 || cap(s.ids) != 64 {
			t.Fatalf("after release: ids len=%d cap=%d, want 0/64", len(s.ids), cap(s.ids))
		}
		if len(s.pkSlab) != 0 || cap(s.pkSlab) != 64*16 {
			t.Fatalf("after release: pkSlab len=%d cap=%d, want 0/%d", len(s.pkSlab), cap(s.pkSlab), 64*16)
		}

		over := &pointIDSetScratch{
			ids:    make([][]byte, 0, pointIDSetScratchMaxIDs+1),
			pkSlab: make([]byte, 0, pointIDSetScratchMaxPKSlabCap+16),
		}
		releasePointIDSetScratch(over)
		if over.ids != nil {
			t.Fatalf("oversized scratch.ids not dropped: cap=%d", cap(over.ids))
		}
		if over.pkSlab != nil {
			t.Fatalf("oversized scratch.pkSlab not dropped: cap=%d", cap(over.pkSlab))
		}
	})

	t.Run("OversizedListPreservesReusableScratchBuffers", func(t *testing.T) {
		s := &pointIDSetScratch{
			ids:    make([][]byte, 0, 128),
			pkSlab: make([]byte, 0, 128*16),
		}
		origIDsCap := cap(s.ids)
		origSlabCap := cap(s.pkSlab)

		overN := pointIDSetScratchMaxIDs + 17
		overList := make([]Expr, overN)
		for i := 0; i < overN; i++ {
			overList[i] = &LiteralExpr{Val: query.Int64Value(int64(overN - i))}
		}
		overWhere := &InExpr{
			Child: &IdentExpr{Parts: []string{"id"}},
			List:  overList,
		}

		got, ok, err := extractPointIDSetPredicateForSchemaWithScratch(overWhere, nil, schema, "accounts", "", s)
		if err != nil || !ok || len(got) != overN {
			t.Fatalf("oversized extract: ok=%v len=%d err=%v", ok, len(got), err)
		}
		if cap(s.ids) != origIDsCap {
			t.Fatalf("oversized extract overwrote scratch.ids: cap=%d want %d", cap(s.ids), origIDsCap)
		}
		if cap(s.pkSlab) != origSlabCap {
			t.Fatalf("oversized extract overwrote scratch.pkSlab: cap=%d want %d", cap(s.pkSlab), origSlabCap)
		}
		for i := 1; i < len(got); i++ {
			if bytes.Compare(got[i-1], got[i]) >= 0 {
				t.Fatalf("oversized ids not strictly sorted at %d: %q >= %q", i, got[i-1], got[i])
			}
		}
	})

	t.Run("ZeroAllocsWarmSteadyState", func(t *testing.T) {
		if sqlRaceEnabled {
			t.Skip("exact zero-alloc assertions are incompatible with -race instrumentation")
		}
		const n = 1024
		list := make([]Expr, n)
		for i := 0; i < n; i++ {
			list[i] = &LiteralExpr{Val: query.Int64Value(int64(n - i))}
		}
		where := &InExpr{
			Child: &IdentExpr{Parts: []string{"id"}},
			List:  list,
		}

		// Warm pool with >= 1024 IDs / 16 KiB pkSlab.
		s := acquirePointIDSetScratch()
		got, ok, err := extractPointIDSetPredicateForSchemaWithScratch(where, nil, schema, "accounts", "", s)
		if err != nil || !ok || len(got) != n {
			releasePointIDSetScratch(s)
			t.Fatalf("warmup extract: ok=%v len=%d err=%v", ok, len(got), err)
		}
		releasePointIDSetScratch(s)

		allocs := testing.AllocsPerRun(50, func() {
			sc := acquirePointIDSetScratch()
			ids, gOK, gErr := extractPointIDSetPredicateForSchemaWithScratch(where, nil, schema, "accounts", "", sc)
			if gErr != nil || !gOK || len(ids) != n {
				releasePointIDSetScratch(sc)
				t.Fatalf("steady-state extract: ok=%v len=%d err=%v", gOK, len(ids), gErr)
			}
			releasePointIDSetScratch(sc)
		})
		if allocs != 0 {
			t.Fatalf("extractPointIDSetPredicateForSchemaWithScratch(n=%d) allocs=%.1f, want 0", n, allocs)
		}
	})
}

func TestW25_BatchSliceAndPointIDSetPoolsConcurrent(t *testing.T) {
	schema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
		},
	}

	const (
		goroutines = 8
		iters      = 64
	)

	var wg sync.WaitGroup
	errCh := make(chan error, goroutines*2)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			payload := []byte("concurrent-update")
			for i := 0; i < iters; i++ {
				n := 32 + ((gid*17 + i*31) % 512)
				sp, s := acquireUpdateReplaceBatchSlice(n)
				for j := 0; j < n; j++ {
					s = append(s, payload)
				}
				if len(s) != n {
					releaseUpdateReplaceBatchSlice(sp, s)
					t.Errorf("gid=%d iter=%d len=%d want %d", gid, i, len(s), n)
					return
				}
				releaseUpdateReplaceBatchSlice(sp, s)
			}
		}(g)

		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			const n = 128
			list := make([]Expr, n)
			for i := 0; i < n; i++ {
				list[i] = &LiteralExpr{Val: query.Int64Value(int64(gid*1000 + (n - i)))}
			}
			where := &InExpr{
				Child: &IdentExpr{Parts: []string{"id"}},
				List:  list,
			}
			for i := 0; i < iters; i++ {
				sc := acquirePointIDSetScratch()
				ids, ok, err := extractPointIDSetPredicateForSchemaWithScratch(where, nil, schema, "accounts", "", sc)
				if err != nil {
					releasePointIDSetScratch(sc)
					errCh <- err
					return
				}
				if !ok || len(ids) != n {
					releasePointIDSetScratch(sc)
					t.Errorf("gid=%d iter=%d ok=%v len=%d want %d", gid, i, ok, len(ids), n)
					return
				}
				for j := 1; j < len(ids); j++ {
					if bytes.Compare(ids[j-1], ids[j]) >= 0 {
						releasePointIDSetScratch(sc)
						t.Errorf("gid=%d iter=%d unsorted at %d", gid, i, j)
						return
					}
				}
				releasePointIDSetScratch(sc)
			}
		}(g)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pool test error: %v", err)
	}
}
