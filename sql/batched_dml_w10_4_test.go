package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w10_4_openNativeCOWDB(tb testing.TB) (*treedb.DB, *collections.CollectionManager, *Connector, *stdsql.DB) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return owner, mgr, conn, db
}

func w10_4_cowStatUint64(tb testing.TB, owner *treedb.DB, key string) uint64 {
	tb.Helper()
	stats := owner.Stats()
	raw, ok := stats[key]
	if !ok {
		tb.Fatalf("missing stat %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		tb.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func w10_4_buildUpdateFromValuesSQL(table string, ids []int, deltas []int64) string {
	var b strings.Builder
	b.Grow(64 + len(ids)*16)
	fmt.Fprintf(&b, `UPDATE %s SET balance = balance + v.delta FROM (VALUES `, table)
	for i := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d)", ids[i], deltas[i])
	}
	fmt.Fprintf(&b, `) AS v(id, delta) WHERE %s.id = v.id`, table)
	return b.String()
}

func w10_4_ptrInSlice(slice, container []byte) bool {
	if len(slice) == 0 || len(container) == 0 {
		return false
	}
	p := uintptr(unsafe.Pointer(&slice[0]))
	lo := uintptr(unsafe.Pointer(&container[0]))
	hi := lo + uintptr(len(container))
	return p >= lo && p+uintptr(len(slice)) <= hi
}

func TestW10_4_PatchSlabIsolationOverflowAndRollbackCorrectness(t *testing.T) {
	_, mgr, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()

	t.Run("SlabUnit3IndexIsolationOverflowAndLargeDoc", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_slab (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		largeNote := strings.Repeat("L", 10<<10) // > 8 KiB
		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_slab (id, balance, note) VALUES (1, 100, 'short')`); err != nil {
			t.Fatalf("INSERT 1: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_slab (id, balance, note) VALUES (2, 200, $1)`, largeNote); err != nil {
			t.Fatalf("INSERT 2: %v", err)
		}

		col, err := mgr.OpenCollection("w10_4_slab")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, ok := rowSchemaPKColWithIndex(schema)
		if !ok {
			t.Fatal("missing PK column")
		}
		id1, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
		if err != nil {
			t.Fatal(err)
		}
		id2, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
		if err != nil {
			t.Fatal(err)
		}
		doc1, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}
		doc2, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}
		if len(doc2) <= sqlPatchDocSlabDirectMinBytes {
			t.Fatalf("expected large doc > %d bytes, got %d", sqlPatchDocSlabDirectMinBytes, len(doc2))
		}

		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		defer func() { _ = mat.Close() }()

		slab := newSQLPatchDocSlab(1024)
		balCol, _ := rowSchemaColumnByName(schema, "balance")
		noteCol, _ := rowSchemaColumnByName(schema, "note")

		// 1. Pack 3 small rows into the same 64 KiB chunk; verify 3-index slicing
		//    and append isolation.
		var slices [][]byte
		var snapshots [][]byte
		for i := 0; i < 3; i++ {
			ops := []compiledUpdateOp{{
				Path:     "balance",
				Kind:     updateOpInc,
				DeltaI64: int64(i + 1),
				RowCol:   &balCol,
			}}
			dst := slab.reserveDst(len(doc1))
			if dst == nil {
				t.Fatalf("row %d: expected non-nil slab dst", i)
			}
			repl, _, chg, err := patchDocBytesForTxWithMatProjInto(dst, col, collections.DocumentFormatTemplateV1, doc1, nil, false, ops, mat, nil, nil)
			if err != nil || !chg {
				t.Fatalf("row %d patch: chg=%v err=%v", i, chg, err)
			}
			repl = slab.finish(dst, repl)
			if cap(repl) != len(repl) {
				t.Fatalf("row %d: expected 3-index slice cap==len (%d), got cap=%d", i, len(repl), cap(repl))
			}
			if !w10_4_ptrInSlice(repl, slab.chunk) {
				t.Fatalf("row %d: expected slice backed by active slab chunk", i)
			}
			slices = append(slices, repl)
			snapshots = append(snapshots, append([]byte(nil), repl...))
		}
		// Appending to slice[0] MUST allocate a fresh slice and NEVER touch slice[1] or slice[2].
		_ = append(slices[0], 0xAA, 0xBB, 0xCC, 0xDD)
		for i := range slices {
			if !bytes.Equal(slices[i], snapshots[i]) {
				t.Fatalf("slice[%d] corrupted after append to slice[0]", i)
			}
		}

		// 2. Large doc (> 8 KiB) must allocate directly without discarding active chunk.
		activeChunkBeforeLarge := slab.chunk
		activeOffBeforeLarge := slab.off
		largeDst := slab.reserveDst(len(doc2))
		if largeDst != nil {
			t.Fatalf("expected nil dst for large doc (%d bytes)", len(doc2))
		}
		largeRepl, _, chg, err := patchDocBytesForTxWithMatProjInto(largeDst, col, collections.DocumentFormatTemplateV1, doc2, nil, false, []compiledUpdateOp{{
			Path:     "balance",
			Kind:     updateOpInc,
			DeltaI64: 5,
			RowCol:   &balCol,
		}}, mat, nil, nil)
		if err != nil || !chg {
			t.Fatalf("large doc patch: chg=%v err=%v", chg, err)
		}
		largeRepl = slab.finish(largeDst, largeRepl)
		if w10_4_ptrInSlice(largeRepl, activeChunkBeforeLarge) {
			t.Fatalf("large doc should not live in active 64 KiB chunk")
		}
		if len(slab.chunk) == 0 || &slab.chunk[0] != &activeChunkBeforeLarge[0] || slab.off != activeOffBeforeLarge {
			t.Fatalf("large doc disturbed active slab chunk state")
		}

		// 3. Force chunk-boundary overflow: leave remaining space >= len(doc1)
		//    but smaller than the patched output (2 KiB note), so reserveDst hands
		//    out chunk tail and PatchTemplateV1DocumentInto overflows into an owned
		//    slice. Prior rows in oldChunk must stay intact and next row rolls to a
		//    fresh 64 KiB chunk.
		oldChunk := slab.chunk
		slab.off = len(slab.chunk) - (len(doc1) + 16)
		overflowDst := slab.reserveDst(len(doc1))
		if overflowDst == nil || cap(overflowDst) != len(doc1)+16 {
			t.Fatalf("expected tail dst cap=%d, got cap=%d", len(doc1)+16, cap(overflowDst))
		}
		bigNote := strings.Repeat("X", 2048)
		overflowRepl, _, chg, err := patchDocBytesForTxWithMatProjInto(overflowDst, col, collections.DocumentFormatTemplateV1, doc1, nil, false, []compiledUpdateOp{{
			Path:   "note",
			Kind:   updateOpSet,
			Val:    query.StringValue(bigNote),
			RowCol: &noteCol,
		}}, mat, nil, nil)
		if err != nil || !chg {
			t.Fatalf("overflow patch: chg=%v err=%v", chg, err)
		}
		overflowRepl = slab.finish(overflowDst, overflowRepl)
		if w10_4_ptrInSlice(overflowRepl, oldChunk) {
			t.Fatalf("overflowed row should have returned an owned slice outside oldChunk")
		}
		if slab.chunk != nil || slab.off != 0 {
			t.Fatalf("expected slab to clear chunk on overflow so next row allocates fresh chunk, got off=%d chunkNil=%v", slab.off, slab.chunk == nil)
		}
		// Prior rows in oldChunk must remain byte-for-byte intact.
		for i := range slices {
			if !bytes.Equal(slices[i], snapshots[i]) {
				t.Fatalf("slice[%d] corrupted after chunk overflow", i)
			}
		}
		// Next small row must allocate a brand-new 64 KiB chunk.
		nextDst := slab.reserveDst(len(doc1))
		if nextDst == nil || cap(nextDst) != sqlPatchDocSlabChunkBytes {
			t.Fatalf("expected fresh 64 KiB chunk after overflow, got cap=%d", cap(nextDst))
		}
		if &slab.chunk[0] == &oldChunk[0] {
			t.Fatalf("expected distinct chunk backing array after overflow")
		}

		// 4. Verify origSlab.copy 3-index isolation, empty/nil, and > 8 KiB direct copy.
		var origSlab sqlPatchDocSlab
		if got := origSlab.copy(nil); got != nil {
			t.Fatalf("origSlab.copy(nil) = %#v, want nil", got)
		}
		if got := origSlab.copy([]byte{}); got == nil || len(got) != 0 {
			t.Fatalf("origSlab.copy(empty) = %#v, want empty non-nil", got)
		}
		c1 := origSlab.copy([]byte("alpha"))
		c2 := origSlab.copy([]byte("bravo"))
		if cap(c1) != len(c1) || cap(c2) != len(c2) {
			t.Fatalf("expected 3-index copies, got cap(c1)=%d cap(c2)=%d", cap(c1), cap(c2))
		}
		_ = append(c1, 'Z', 'Z', 'Z')
		if string(c2) != "bravo" {
			t.Fatalf("origSlab.copy c2 corrupted: %q", string(c2))
		}
		bigSrc := bytes.Repeat([]byte("Q"), sqlPatchDocSlabDirectMinBytes+128)
		bigCopy := origSlab.copy(bigSrc)
		if !bytes.Equal(bigCopy, bigSrc) || w10_4_ptrInSlice(bigCopy, origSlab.chunk) {
			t.Fatalf("expected large origSlab.copy to allocate directly")
		}
	})

	t.Run("FinishRetainsChunkOnNonOverflowAndHardensZeroLen", func(t *testing.T) {
		slab := newSQLPatchDocSlab(1024)
		dst := slab.reserveDst(128)
		if dst == nil || slab.chunk == nil {
			t.Fatal("expected active 64 KiB chunk")
		}
		origChunk := slab.chunk

		// 1. Zero-len slice pointing into slab chunk (dst[:0]) must return []byte{}
		//    with cap == 0 (never aliasing slab.chunk) without advancing or rolling slab.
		emptyRes := slab.finish(dst, dst[:0])
		if emptyRes == nil || len(emptyRes) != 0 || cap(emptyRes) != 0 {
			t.Fatalf("finish(dst, dst[:0]) = len=%d cap=%d nil=%v, want non-nil len=0 cap=0", len(emptyRes), cap(emptyRes), emptyRes == nil)
		}
		if slab.chunk == nil || &slab.chunk[0] != &origChunk[0] || slab.off != 0 {
			t.Fatalf("zero-len finish disturbed active slab chunk")
		}
		// Nil empty slice also returns len=0, cap=0 safely.
		nilRes := slab.finish(dst, nil)
		if nilRes == nil || len(nilRes) != 0 || cap(nilRes) != 0 {
			t.Fatalf("finish(dst, nil) = len=%d cap=%d nil=%v, want non-nil len=0 cap=0", len(nilRes), cap(nilRes), nilRes == nil)
		}

		// 2. Independent non-slab allocation while chunk has room (e.g. generated
		//    column Pass 1 when Pass 2 is a no-op) must keep the active chunk intact.
		ownedSmall := []byte("independent-non-slab-owned-doc")
		gotOwned := slab.finish(dst, ownedSmall)
		if !bytes.Equal(gotOwned, ownedSmall) || &gotOwned[0] != &ownedSmall[0] {
			t.Fatalf("expected owned slice to be returned as-is")
		}
		if slab.chunk == nil || &slab.chunk[0] != &origChunk[0] || slab.off != 0 {
			t.Fatalf("non-overflow independent alloc wrongly discarded active 64 KiB chunk")
		}

		// 3. Oversized (> 8 KiB) patched result must NOT discard the active chunk
		//    even when len(reencoded) > remaining.
		slab.off = len(slab.chunk) - 4096
		tailDst := slab.reserveDst(128)
		oversized := bytes.Repeat([]byte("O"), sqlPatchDocSlabDirectMinBytes+256)
		gotOversized := slab.finish(tailDst, oversized)
		if len(gotOversized) != len(oversized) || &gotOversized[0] != &oversized[0] {
			t.Fatalf("expected oversized slice returned directly")
		}
		if slab.chunk == nil || &slab.chunk[0] != &origChunk[0] || slab.off != len(origChunk)-4096 {
			t.Fatalf("oversized (> 8 KiB) patched slice wrongly discarded active 64 KiB chunk")
		}

		// 4. True chunk-tail overflow (len <= 8 KiB && len > remaining) MUST roll
		//    slab.chunk = nil; slab.off = 0 so next row allocates a fresh chunk.
		slab.off = len(slab.chunk) - 256
		overflowDst := slab.reserveDst(128)
		overflowOwned := bytes.Repeat([]byte("V"), 512)
		gotOverflow := slab.finish(overflowDst, overflowOwned)
		if !bytes.Equal(gotOverflow, overflowOwned) || &gotOverflow[0] != &overflowOwned[0] {
			t.Fatalf("expected overflow owned slice returned directly")
		}
		if slab.chunk != nil || slab.off != 0 {
			t.Fatalf("true tail overflow failed to roll chunk: chunkNil=%v off=%d", slab.chunk == nil, slab.off)
		}

		// 5. Generated-column table where unrelated column changes (Pass 2 is a no-op):
		//    verify directly via sqlPatchDocSlab + patchDocBytesWithGeneratedColsMatProjInto
		//    across consecutive rows that the active 64 KiB chunk is NOT discarded per row,
		//    and verify end-to-end multi-row SQL UPDATE results.
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_gen_noop (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			doubled BIGINT GENERATED ALWAYS AS (balance * 2) STORED,
			note TEXT
		)`); err != nil {
			t.Fatalf("CREATE TABLE w10_4_gen_noop: %v", err)
		}
		const nGenRows = 8
		for i := 1; i <= nGenRows; i++ {
			if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_gen_noop (id, balance, note) VALUES ($1, $2, $3)`, i, i*10, fmt.Sprintf("init-%d", i)); err != nil {
				t.Fatalf("INSERT gen_noop %d: %v", i, err)
			}
		}
		col, err := mgr.OpenCollection("w10_4_gen_noop")
		if err != nil {
			t.Fatalf("OpenCollection w10_4_gen_noop: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, _ := rowSchemaPKColWithIndex(schema)
		noteCol, _ := rowSchemaColumnByName(schema, "note")
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		defer func() { _ = mat.Close() }()

		var genSlab sqlPatchDocSlab
		var firstChunkPtr *byte
		for i := 1; i <= nGenRows; i++ {
			idBytes, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: int64(i)})
			if err != nil {
				t.Fatal(err)
			}
			cur, found, err := col.GetInto(idBytes, nil)
			if err != nil || !found {
				t.Fatalf("GetInto id=%d: found=%v err=%v", i, found, err)
			}
			pDst := genSlab.reserveDst(len(cur))
			if firstChunkPtr == nil {
				firstChunkPtr = &genSlab.chunk[0]
			}
			repl, _, chg, err := patchDocBytesWithGeneratedColsMatProjInto(pDst, ctx, mgr, col, schema, "w10_4_gen_noop", idBytes, collections.DocumentFormatTemplateV1, cur, nil, false, []compiledUpdateOp{{
				Path:   "note",
				Kind:   updateOpSet,
				Val:    query.StringValue(fmt.Sprintf("patched-%d", i)),
				RowCol: &noteCol,
			}}, mat, nil, nil)
			if err != nil || !chg || len(repl) == 0 {
				t.Fatalf("gen_noop patch row %d: chg=%v len=%d err=%v", i, chg, len(repl), err)
			}
			_ = genSlab.finish(pDst, repl)
			if genSlab.chunk == nil || &genSlab.chunk[0] != firstChunkPtr {
				t.Fatalf("row %d: active 64 KiB chunk was unexpectedly discarded on generated-col no-op pass", i)
			}
		}

		// End-to-end multi-row SQL UPDATE changing only the unrelated note column.
		var sqlB strings.Builder
		sqlB.WriteString(`UPDATE w10_4_gen_noop SET note = v.new_note FROM (VALUES `)
		for i := 1; i <= nGenRows; i++ {
			if i > 1 {
				sqlB.WriteByte(',')
			}
			fmt.Fprintf(&sqlB, "(%d, 'updated-%d')", i, i)
		}
		sqlB.WriteString(`) AS v(id, new_note) WHERE w10_4_gen_noop.id = v.id`)
		txGen, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		res, err := txGen.ExecContext(ctx, sqlB.String())
		if err != nil {
			_ = txGen.Rollback()
			t.Fatalf("multi-row gen_noop UPDATE: %v", err)
		}
		if aff, _ := res.RowsAffected(); aff != nGenRows {
			_ = txGen.Rollback()
			t.Fatalf("affected=%d want %d", aff, nGenRows)
		}
		if err := txGen.Commit(); err != nil {
			t.Fatalf("txGen Commit: %v", err)
		}
		for i := 1; i <= nGenRows; i++ {
			var gotBal, gotDoubled int64
			var gotNote string
			if err := db.QueryRowContext(ctx, `SELECT balance, doubled, note FROM w10_4_gen_noop WHERE id = $1`, i).Scan(&gotBal, &gotDoubled, &gotNote); err != nil {
				t.Fatalf("SELECT gen_noop id=%d: %v", i, err)
			}
			wantBal := int64(i * 10)
			wantNote := fmt.Sprintf("updated-%d", i)
			if gotBal != wantBal || gotDoubled != wantBal*2 || gotNote != wantNote {
				t.Fatalf("gen_noop id=%d got=(%d,%d,%q) want=(%d,%d,%q)", i, gotBal, gotDoubled, gotNote, wantBal, wantBal*2, wantNote)
			}
		}
	})

	t.Run("ProgressiveSizingAndSmallBatchBypass", func(t *testing.T) {
		// 1. Batches of <= 2 rows bypass slab completely (singleOnly) and allocate
		//    exact-sized copies without pinning 64 KiB chunks.
		for _, n := range []int{1, 2} {
			s := newSQLPatchDocSlab(n)
			if !s.singleOnly {
				t.Fatalf("newSQLPatchDocSlab(%d).singleOnly = false, want true", n)
			}
			if dst := s.reserveDst(128); dst != nil {
				t.Fatalf("newSQLPatchDocSlab(%d).reserveDst = non-nil (cap=%d), want nil", n, cap(dst))
			}
			cp := s.copy([]byte("exact-small"))
			if string(cp) != "exact-small" || len(cp) != len("exact-small") || cap(cp) != len("exact-small") {
				t.Fatalf("newSQLPatchDocSlab(%d).copy got len=%d cap=%d val=%q", n, len(cp), cap(cp), string(cp))
			}
			if s.chunk != nil {
				t.Fatalf("newSQLPatchDocSlab(%d) unexpectedly allocated slab chunk", n)
			}
			// reset() preserves singleOnly.
			s.reset()
			if !s.singleOnly || s.reserveDst(128) != nil {
				t.Fatalf("newSQLPatchDocSlab(%d) lost singleOnly after reset()", n)
			}
		}

		// 2. Small multi-row batch (expectedRows=8) starts at 4 KiB (not 64 KiB)
		//    and doubles up to 64 KiB cap across chunk rollovers.
		s8 := newSQLPatchDocSlab(8)
		if s8.singleOnly {
			t.Fatal("newSQLPatchDocSlab(8) should not be singleOnly")
		}
		wantCaps := []int{4 << 10, 8 << 10, 16 << 10, 32 << 10, 64 << 10, 64 << 10}
		for step, wantCap := range wantCaps {
			dst := s8.reserveDst(128)
			if dst == nil || cap(dst) != wantCap || len(s8.chunk) != wantCap {
				t.Fatalf("step %d: got chunk cap=%d, want %d", step, cap(dst), wantCap)
			}
			// Fill chunk so next reserveDst forces a rollover.
			s8.off = len(s8.chunk)
		}

		// 3. Zero-value slab starts at 4 KiB and bumps chunk to fit a 6 KiB doc (<= 8 KiB).
		var zeroSlab sqlPatchDocSlab
		if dst := zeroSlab.reserveDst(128); dst == nil || cap(dst) != sqlPatchDocSlabMinBytes {
			t.Fatalf("zero-value slab initial cap=%d want %d", cap(dst), sqlPatchDocSlabMinBytes)
		}
		zeroSlab.off = len(zeroSlab.chunk) - 64
		if dst := zeroSlab.reserveDst(6 << 10); dst == nil || cap(dst) != 8<<10 {
			t.Fatalf("zero-value slab bump for 6 KiB doc cap=%d want %d", cap(dst), 8<<10)
		}

		// 4. Large batch (expectedRows=1024) starts immediately at 64 KiB and
		//    reset() drops chunk/off while preserving chunkCap hint.
		s1024 := newSQLPatchDocSlab(1024)
		if dst := s1024.reserveDst(128); dst == nil || cap(dst) != sqlPatchDocSlabChunkBytes {
			t.Fatalf("newSQLPatchDocSlab(1024) initial cap=%d want %d", cap(dst), sqlPatchDocSlabChunkBytes)
		}
		s1024.reset()
		if s1024.chunk != nil || s1024.off != 0 || s1024.chunkCap != sqlPatchDocSlabChunkBytes {
			t.Fatalf("s1024.reset() chunkNil=%v off=%d chunkCap=%d", s1024.chunk == nil, s1024.off, s1024.chunkCap)
		}

		// 5. End-to-end 2-row REPEATABLE READ UPDATE and 2-row RC delta rebase
		//    with commit-time conflict both work cleanly with zero slab pinning.
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_small2 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w10_4_small2: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_small2 (id, balance, note) VALUES (1, 100, 'a'), (2, 200, 'b')`); err != nil {
			t.Fatalf("INSERT w10_4_small2: %v", err)
		}
		txRR, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txRR.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("w10_4_small2", []int{1, 2}, []int64{10, 20})); err != nil {
			_ = txRR.Rollback()
			t.Fatalf("2-row RR UPDATE: %v", err)
		}
		if err := txRR.Commit(); err != nil {
			t.Fatalf("2-row RR Commit: %v", err)
		}

		q2 := w10_4_buildUpdateFromValuesSQL("w10_4_small2", []int{1, 2}, []int64{5, 7})
		txRC1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		txRC2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = txRC1.Rollback()
			t.Fatal(err)
		}
		if _, err := txRC1.ExecContext(ctx, q2); err != nil {
			_ = txRC1.Rollback()
			_ = txRC2.Rollback()
			t.Fatalf("2-row RC1 UPDATE: %v", err)
		}
		if _, err := txRC2.ExecContext(ctx, q2); err != nil {
			_ = txRC1.Rollback()
			_ = txRC2.Rollback()
			t.Fatalf("2-row RC2 UPDATE: %v", err)
		}
		if err := txRC1.Commit(); err != nil {
			_ = txRC2.Rollback()
			t.Fatalf("2-row RC1 Commit: %v", err)
		}
		if err := txRC2.Commit(); err != nil {
			t.Fatalf("2-row RC2 Commit: %v", err)
		}
		for _, tc := range []struct {
			id   int
			want int64
		}{{1, 120}, {2, 234}} {
			var got int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM w10_4_small2 WHERE id = $1`, tc.id).Scan(&got); err != nil {
				t.Fatalf("SELECT w10_4_small2 id=%d: %v", tc.id, err)
			}
			if got != tc.want {
				t.Fatalf("w10_4_small2 id=%d balance=%d want %d", tc.id, got, tc.want)
			}
		}
	})

	t.Run("TemplateNotFoundRefreshRetryWithSlab", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_tpl (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, meta JSONB)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_tpl (id, balance) VALUES (1, 50)`); err != nil {
			t.Fatalf("INSERT 1: %v", err)
		}
		col, err := mgr.OpenCollection("w10_4_tpl")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Capture an older materializer BEFORE a brand-new template shape is learned.
		oldMat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		defer func() { _ = oldMat.Close() }()

		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_tpl (id, balance, meta) VALUES (2, 75, '{"w10_4_fresh_shape":{"a":1,"b":[2,3]}}')`); err != nil {
			t.Fatalf("INSERT 2 new shape: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, _ := rowSchemaPKColWithIndex(schema)
		balCol, _ := rowSchemaColumnByName(schema, "balance")
		id2, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
		if err != nil {
			t.Fatal(err)
		}
		doc2, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}

		var slab sqlPatchDocSlab
		dst := slab.reserveDst(len(doc2))
		repl, _, chg, err := patchDocBytesForTxWithMatProjInto(dst, col, collections.DocumentFormatTemplateV1, doc2, nil, false, []compiledUpdateOp{{
			Path:     "balance",
			Kind:     updateOpInc,
			DeltaI64: 25,
			RowCol:   &balCol,
		}}, oldMat, nil, nil)
		if err != nil || !chg {
			t.Fatalf("patchDocBytesForTxWithMatProjInto with stale mat: chg=%v err=%v", chg, err)
		}
		repl = slab.finish(dst, repl)
		if cap(repl) != len(repl) {
			t.Fatalf("expected 3-index slice after refresh retry, got len=%d cap=%d", len(repl), cap(repl))
		}
		nt, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, repl, nil, false, id2, schema)
		if err != nil {
			t.Fatalf("extractSchemaTupleFromTxDoc: %v", err)
		}
		if nt[1].I64 != 100 {
			t.Fatalf("patched balance=%d want 100", nt[1].I64)
		}
	})

	t.Run("MultiRowLockedUpdateChunkRolloverGeneratedColsAndRollback", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_upd (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL CHECK (balance >= 0),
			doubled BIGINT GENERATED ALWAYS AS (balance * 2) STORED,
			note TEXT
		)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		// Seed 80 rows (~1 KiB notes each => > 80 KiB total, crossing the 64 KiB
		// slab chunk boundary for both origSlab and patchSlab) plus row 10 with
		// a > 8 KiB note to exercise direct alloc in the middle of the batch.
		const nRows = 80
		origNotes := make([]string, nRows+1)
		origBals := make([]int64, nRows+1)
		for i := 1; i <= nRows; i++ {
			note := fmt.Sprintf("row-%03d-", i) + strings.Repeat("a", 1024)
			if i == 10 {
				note = fmt.Sprintf("large-%03d-", i) + strings.Repeat("B", 10<<10)
			}
			origNotes[i] = note
			origBals[i] = int64(1000 + i)
			if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_upd (id, balance, note) VALUES ($1, $2, $3)`, i, origBals[i], note); err != nil {
				t.Fatalf("INSERT %d: %v", i, err)
			}
		}

		// 1. Multi-row REPEATABLE READ UPDATE crossing 64 KiB slab chunks,
		//    including a no-op row (delta=0) and a >8 KiB row (id=10).
		ids := make([]int, nRows)
		deltas := make([]int64, nRows)
		for i := 0; i < nRows; i++ {
			ids[i] = i + 1
			if i == 5 {
				deltas[i] = 0 // unchanged row
			} else {
				deltas[i] = int64(10 + (i % 7))
			}
		}
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		res, err := tx.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("w10_4_upd", ids, deltas))
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("multi-row RR UPDATE: %v", err)
		}
		if aff, _ := res.RowsAffected(); aff != nRows {
			_ = tx.Rollback()
			t.Fatalf("affected=%d want %d", aff, nRows)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		for i := 1; i <= nRows; i++ {
			wantBal := origBals[i] + deltas[i-1]
			var gotBal, gotDoubled int64
			var gotNote string
			if err := db.QueryRowContext(ctx, `SELECT balance, doubled, note FROM w10_4_upd WHERE id = $1`, i).Scan(&gotBal, &gotDoubled, &gotNote); err != nil {
				t.Fatalf("SELECT id=%d: %v", i, err)
			}
			if gotBal != wantBal || gotDoubled != wantBal*2 || gotNote != origNotes[i] {
				t.Fatalf("id=%d got=(%d,%d,len=%d) want=(%d,%d,len=%d)", i, gotBal, gotDoubled, len(gotNote), wantBal, wantBal*2, len(origNotes[i]))
			}
			origBals[i] = wantBal
		}

		// 2. Mid-batch CHECK violation on last row (row N-1): verify rows 0, 1,
		//    and N-1 are completely rolled back to their exact original bytes.
		failDeltas := make([]int64, nRows)
		for i := 0; i < nRows-1; i++ {
			failDeltas[i] = 500
		}
		failDeltas[nRows-1] = -999999 // violates CHECK (balance >= 0) on row N-1
		txFail, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txFail.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("w10_4_upd", ids, failDeltas)); err == nil {
			_ = txFail.Rollback()
			t.Fatal("expected CHECK violation on last row, got nil")
		}
		if err := txFail.Commit(); err != nil {
			t.Fatalf("Commit after failed statement: %v", err)
		}
		for _, checkID := range []int{1, 2, 10, nRows} {
			var gotBal, gotDoubled int64
			var gotNote string
			if err := db.QueryRowContext(ctx, `SELECT balance, doubled, note FROM w10_4_upd WHERE id = $1`, checkID).Scan(&gotBal, &gotDoubled, &gotNote); err != nil {
				t.Fatalf("post-rollback SELECT id=%d: %v", checkID, err)
			}
			if gotBal != origBals[checkID] || gotDoubled != origBals[checkID]*2 || gotNote != origNotes[checkID] {
				t.Fatalf("post-rollback id=%d got=(%d,%d,len=%d) want=(%d,%d,len=%d)", checkID, gotBal, gotDoubled, len(gotNote), origBals[checkID], origBals[checkID]*2, len(origNotes[checkID]))
			}
		}

		// 3. Multi-row PK update collision on last row (exercises touchesPK +
		//    rollbackUpdates on rows 0, 1, ..., N-2).
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_pk_rb (id BIGINT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w10_4_pk_rb: %v", err)
		}
		for _, r := range []struct {
			id  int
			val string
		}{{1, "orig-1"}, {2, "orig-2"}, {3, "orig-3"}, {100, "blocker-100"}} {
			if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_pk_rb (id, val) VALUES ($1, $2)`, r.id, r.val); err != nil {
				t.Fatalf("INSERT pk_rb %d: %v", r.id, err)
			}
		}
		txPK, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		// Row 0 (id=1->11) succeeds, row 1 (id=2->12) succeeds, row 2 (id=3->100) collides with existing id=100.
		_, err = txPK.ExecContext(ctx, `UPDATE w10_4_pk_rb SET id = v.new_id, val = v.new_val FROM (VALUES (1, 11, 'mut-1'), (2, 12, 'mut-2'), (3, 100, 'mut-3')) AS v(old_id, new_id, new_val) WHERE w10_4_pk_rb.id = v.old_id`)
		if err == nil {
			_ = txPK.Rollback()
			t.Fatal("expected duplicate PK error on row 2, got nil")
		}
		if err := txPK.Commit(); err != nil {
			t.Fatalf("txPK Commit: %v", err)
		}
		for _, r := range []struct {
			id  int
			val string
		}{{1, "orig-1"}, {2, "orig-2"}, {3, "orig-3"}, {100, "blocker-100"}} {
			var got string
			if err := db.QueryRowContext(ctx, `SELECT val FROM w10_4_pk_rb WHERE id = $1`, r.id).Scan(&got); err != nil {
				t.Fatalf("post-pk-rollback SELECT id=%d: %v", r.id, err)
			}
			if got != r.val {
				t.Fatalf("post-pk-rollback id=%d val=%q want %q", r.id, got, r.val)
			}
		}

		// 4. Single-row no-constraint update (needOriginal == false path).
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_single (id BIGINT PRIMARY KEY, val BIGINT)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO w10_4_single (id, val) VALUES (1, 10)`); err != nil {
			t.Fatal(err)
		}
		txS, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := txS.ExecContext(ctx, `UPDATE w10_4_single SET val = val + 5 WHERE id = 1`); err != nil {
			_ = txS.Rollback()
			t.Fatal(err)
		}
		if err := txS.Commit(); err != nil {
			t.Fatal(err)
		}
		var singleVal int64
		if err := db.QueryRowContext(ctx, `SELECT val FROM w10_4_single WHERE id = 1`).Scan(&singleVal); err != nil {
			t.Fatal(err)
		}
		if singleVal != 15 {
			t.Fatalf("single-row val=%d want 15", singleVal)
		}
	})
}

func TestW10_4_IndexedCommitRebaseProjectorReuseRetryAndCleanup(t *testing.T) {
	owner, mgr, _, db := w10_4_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0), note TEXT, meta JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const numAccounts = 64
	for i := 1; i <= numAccounts; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES ($1, 1000)`, i); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	baseActiveCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts")

	t.Run("ProjectorReuseCountOnMultiRowCommitRebase", func(t *testing.T) {
		ids := make([]int, 32)
		d1 := make([]int64, 32)
		d2 := make([]int64, 32)
		for i := 0; i < 32; i++ {
			ids[i] = i + 1
			d1[i] = 7
			d2[i] = 13
		}
		q1 := w10_4_buildUpdateFromValuesSQL("accounts", ids, d1)
		q2 := w10_4_buildUpdateFromValuesSQL("accounts", ids, d2)

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatal(err)
		}
		if _, err := tx1.ExecContext(ctx, q1); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, q2); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}

		opensBefore := sqlRCCommitRebaseProjectorOpens.Load()
		reusesBefore := sqlRCCommitRebaseProjectorReuses.Load()
		closesBefore := sqlRCCommitRebaseProjectorCloses.Load()
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
		opensDelta := sqlRCCommitRebaseProjectorOpens.Load() - opensBefore
		reusesDelta := sqlRCCommitRebaseProjectorReuses.Load() - reusesBefore
		closesDelta := sqlRCCommitRebaseProjectorCloses.Load() - closesBefore
		if opensDelta != 1 {
			t.Fatalf("commitProj opens=%d want 1 (reused across all 32 rebased rows)", opensDelta)
		}
		if reusesDelta != 31 {
			t.Fatalf("commitProj reuses=%d want 31", reusesDelta)
		}
		if closesDelta != 1 {
			t.Fatalf("commitProj closes=%d want 1", closesDelta)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-commit cow.views=%d want 0", views)
		}
		if activeCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
			t.Fatalf("post-commit cow.active_cuts=%d want %d", activeCuts, baseActiveCuts)
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("post-commit txMatRegistryLen=%d want 0", regLen)
		}
		for _, id := range ids {
			var bal int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&bal); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if bal != 1020 {
				t.Fatalf("id=%d balance=%d want 1020", id, bal)
			}
		}
	})

	t.Run("CommitProjTemplateNotFoundRefreshAndRetryIdempotence", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE w10_4_refresh_tbl (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0), note TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE w10_4_refresh_tbl: %v", err)
		}
		col, err := mgr.OpenCollection("w10_4_refresh_tbl")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schema := col.Meta().Options.RowSchema
		pkCol, _, _ := rowSchemaPKColWithIndex(schema)
		balCol, _ := rowSchemaColumnByName(schema, "balance")
		id1, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
		if err != nil {
			t.Fatal(err)
		}
		id2, err := EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
		if err != nil {
			t.Fatal(err)
		}
		// Seed rows 1 and 2 with only (id, balance) so only the 2-field root
		// template exists before commitProj is opened.
		doc1Seed, err := collections.EncodeTemplateV1Document([]string{"id", "balance"}, []any{int64(1), int64(1000)})
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document seed1: %v", err)
		}
		doc2Seed, err := collections.EncodeTemplateV1Document([]string{"id", "balance"}, []any{int64(2), int64(1000)})
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document seed2: %v", err)
		}
		if _, err := col.Insert(id1, doc1Seed); err != nil {
			t.Fatalf("col.Insert id1: %v", err)
		}
		if _, err := col.Insert(id2, doc2Seed); err != nil {
			t.Fatalf("col.Insert id2: %v", err)
		}
		doc1, found, err := col.GetInto(id1, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id1: found=%v err=%v", found, err)
		}

		state := &sqlRCRebaseBatchState{
			rebaseCtx: ctx,
			mgr:       mgr,
			col:       col,
			schema:    schema,
			tableName: "w10_4_refresh_tbl",
			targetIDs: [][]byte{id1, id2},
			single: []compiledUpdateOp{{
				Path:     "balance",
				Kind:     updateOpInc,
				DeltaI64: 11,
				RowCol:   &balCol,
			}},
			format:     collections.DocumentFormatTemplateV1,
			ownStmtMat: true,
			hasChecks:  true,
			incPaths:   []string{"balance"},
		}
		defer state.closeCommitResources()

		// Row 0 opens commitProj at snapshot T1 (only 2-field root template exists).
		opensBefore := sqlRCCommitRebaseProjectorOpens.Load()
		refreshesBefore := sqlRCCommitRebaseProjectorRefreshes.Load()
		closesBefore := sqlRCCommitRebaseProjectorCloses.Load()

		repl0, chg0, err := state.applyCommitRebase(0, doc1)
		if err != nil || !chg0 || len(repl0) == 0 {
			t.Fatalf("applyCommitRebase(0): chg=%v len=%d err=%v", chg0, len(repl0), err)
		}
		if state.commitProj == nil {
			t.Fatal("expected commitProj to be lazily opened on row 0")
		}

		// Commit row 2 with the declared 3rd column (note) AFTER commitProj was
		// opened, learning a brand-new 3-field root template ID absent from
		// commitProj's earlier snapshot.
		extraDoc, err := collections.EncodeTemplateV1Document(
			[]string{"id", "balance", "note"},
			[]any{int64(2), int64(1000), "new-root-template"},
		)
		if err != nil {
			t.Fatalf("EncodeTemplateV1Document: %v", err)
		}
		if _, err := col.Replace(id2, extraDoc); err != nil {
			t.Fatalf("col.Replace id2 new root template: %v", err)
		}
		doc2New, found, err := col.GetInto(id2, nil)
		if err != nil || !found {
			t.Fatalf("GetInto id2: found=%v err=%v", found, err)
		}

		// Row 1 hits template-not-found on stale commitProj -> closes & refreshes once.
		repl1, chg1, err := state.applyCommitRebase(1, doc2New)
		if err != nil || !chg1 || len(repl1) == 0 {
			t.Fatalf("applyCommitRebase(1) after new root shape: chg=%v len=%d err=%v", chg1, len(repl1), err)
		}
		if got := sqlRCCommitRebaseProjectorRefreshes.Load() - refreshesBefore; got != 1 {
			t.Fatalf("commitProj refreshes=%d want 1", got)
		}
		if got := sqlRCCommitRebaseProjectorOpens.Load() - opensBefore; got != 2 {
			t.Fatalf("commitProj opens=%d want 2 (initial + refresh)", got)
		}
		if got := sqlRCCommitRebaseProjectorCloses.Load() - closesBefore; got != 1 {
			t.Fatalf("commitProj closes=%d want 1 (stale projector closed on refresh)", got)
		}
		nt1, err := extractSchemaTupleFromTxDoc(col, collections.DocumentFormatTemplateV1, repl1, nil, false, id2, state.schema)
		if err != nil {
			t.Fatalf("extractSchemaTupleFromTxDoc(repl1): %v", err)
		}
		if nt1[1].I64 != 1011 {
			t.Fatalf("rebased id=2 balance=%d want 1011", nt1[1].I64)
		}

		// Simulate commit retry cleanup -> closeCommitResources closes commitProj,
		// sets commitProj = nil, and resets commitPatchSlab; re-entering
		// applyCommitRebase cleanly opens a fresh commitProj and closes it again.
		state.closeCommitResources()
		if state.commitProj != nil || state.commitPatchSlab.chunk != nil {
			t.Fatalf("closeCommitResources left non-nil resources")
		}
		// Idempotent second call must be a no-op.
		state.closeCommitResources()

		replRetry, chgRetry, err := state.applyCommitRebase(0, doc1)
		if err != nil || !chgRetry || len(replRetry) == 0 {
			t.Fatalf("retry applyCommitRebase(0): chg=%v err=%v", chgRetry, err)
		}
		if state.commitProj == nil {
			t.Fatal("expected retry applyCommitRebase to reopen commitProj")
		}
		state.closeCommitResources()
		if state.commitProj != nil {
			t.Fatal("expected commitProj == nil after second cleanup")
		}
		if got := sqlRCCommitRebaseProjectorOpens.Load() - opensBefore; got != 3 {
			t.Fatalf("total commitProj opens=%d want 3", got)
		}
		if got := sqlRCCommitRebaseProjectorCloses.Load() - closesBefore; got != 3 {
			t.Fatalf("total commitProj closes=%d want 3", got)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-refresh cow.views=%d want 0", views)
		}
	})

	t.Run("ZeroLeaseLeaksAcrossSavepointRollbackAbortAndConflict", func(t *testing.T) {
		ids := []int{35, 36, 37, 38}
		deltas := []int64{5, 5, 5, 5}
		q := w10_4_buildUpdateFromValuesSQL("accounts", ids, deltas)

		// 1. Explicit Rollback after staging multi-row RC rebase batch: warm idle
		//    pool once, then verify repeated rollbacks never leak external leases
		//    or bytes above baseline.
		var preRBLeases, preRBBytes uint64
		for iter := 0; iter < 5; iter++ {
			if iter == 1 {
				preRBLeases = w10_4_cowStatUint64(t, owner, "treedb.cache.cow.external_leases")
				preRBBytes = w10_4_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes")
			}
			tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx1.ExecContext(ctx, q); err != nil {
				_ = tx1.Rollback()
				t.Fatal(err)
			}
			if err := tx1.Rollback(); err != nil {
				t.Fatal(err)
			}
			if iter >= 1 {
				if leases := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.external_leases"); leases > preRBLeases {
					t.Fatalf("post-rollback iter=%d external_leases=%d leaked above %d", iter, leases, preRBLeases)
				}
				if extBytes := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.external_bytes"); extBytes > preRBBytes {
					t.Fatalf("post-rollback iter=%d external_bytes=%d leaked above %d", iter, extBytes, preRBBytes)
				}
			}
		}

		// 2. SAVEPOINT + ROLLBACK TO SAVEPOINT evicting a staged rebase batch + Commit.
		opensBefore := sqlRCCommitRebaseProjectorOpens.Load()
		closesBefore := sqlRCCommitRebaseProjectorCloses.Load()
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, q); err != nil {
			_ = tx2.Rollback()
			t.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
			_ = tx2.Rollback()
			t.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("accounts", []int{39, 40, 41, 42}, []int64{9, 9, 9, 9})); err != nil {
			_ = tx2.Rollback()
			t.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
			_ = tx2.Rollback()
			t.Fatal(err)
		}
		// Introduce concurrent conflict on ids 35..38 before tx2 commits so tx2
		// takes the commit-time rebase path on the surviving batch!
		if _, err := db.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("accounts", ids, []int64{2, 2, 2, 2})); err != nil {
			_ = tx2.Rollback()
			t.Fatal(err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		// 3. Conflict causing CHECK failure at commit time (rollback/error unwind).
		tx3, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx3.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("accounts", []int{43, 44}, []int64{-600, -600})); err != nil {
			_ = tx3.Rollback()
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, w10_4_buildUpdateFromValuesSQL("accounts", []int{43, 44}, []int64{-600, -600})); err != nil {
			_ = tx3.Rollback()
			t.Fatal(err)
		}
		if err := tx3.Commit(); err == nil {
			t.Fatal("expected CHECK violation at commit rebase time, got nil")
		}

		if opensDelta, closesDelta := sqlRCCommitRebaseProjectorOpens.Load()-opensBefore, sqlRCCommitRebaseProjectorCloses.Load()-closesBefore; opensDelta != closesDelta {
			t.Fatalf("commitProj opens (%d) != closes (%d) after savepoint/conflict", opensDelta, closesDelta)
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("txMatRegistryLen=%d want 0", regLen)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-lifecycle cow.views=%d want 0", views)
		}
		if activeCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
			t.Fatalf("post-lifecycle cow.active_cuts=%d want %d", activeCuts, baseActiveCuts)
		}
	})

	t.Run("ContendedC16ReadCommittedDeltaRebase", func(t *testing.T) {
		const (
			workers    = 16
			iters      = 12
			batchStart = 45
			batchSize  = 16
		)
		ids := make([]int, batchSize)
		deltas := make([]int64, batchSize)
		for i := 0; i < batchSize; i++ {
			ids[i] = batchStart + i
			deltas[i] = int64(i + 1)
		}
		q := w10_4_buildUpdateFromValuesSQL("accounts", ids, deltas)

		db.SetMaxOpenConns(workers + 4)
		db.SetMaxIdleConns(workers + 4)

		beforeBatchHits := sqlReadCommittedDeltaRebaseBatchHits.Load()
		opensBefore := sqlRCCommitRebaseProjectorOpens.Load()
		closesBefore := sqlRCCommitRebaseProjectorCloses.Load()

		var (
			wg       sync.WaitGroup
			errCount atomic.Int64
			firstErr atomic.Value
		)
		start := make(chan struct{})
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for it := 0; it < iters; it++ {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						if errCount.Add(1) == 1 {
							firstErr.Store(err)
						}
						return
					}
					res, err := tx.ExecContext(ctx, q)
					if err != nil {
						_ = tx.Rollback()
						if errCount.Add(1) == 1 {
							firstErr.Store(err)
						}
						return
					}
					if aff, _ := res.RowsAffected(); aff != batchSize {
						_ = tx.Rollback()
						if errCount.Add(1) == 1 {
							firstErr.Store(fmt.Errorf("affected=%d want %d", aff, batchSize))
						}
						return
					}
					if err := tx.Commit(); err != nil {
						if errCount.Add(1) == 1 {
							firstErr.Store(err)
						}
						return
					}
				}
			}()
		}
		close(start)
		wg.Wait()

		if n := errCount.Load(); n != 0 {
			t.Fatalf("c=%d contended RC delta-rebase failed (%d errors); first: %v", workers, n, firstErr.Load())
		}
		if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatchHits; got != workers*iters {
			t.Fatalf("deltaRebaseBatchHits delta=%d want %d", got, workers*iters)
		}
		opensDelta := sqlRCCommitRebaseProjectorOpens.Load() - opensBefore
		closesDelta := sqlRCCommitRebaseProjectorCloses.Load() - closesBefore
		if opensDelta != closesDelta {
			t.Fatalf("commitProj opens (%d) != closes (%d)", opensDelta, closesDelta)
		}
		for i, id := range ids {
			want := int64(1000) + int64(workers*iters)*deltas[i]
			var got int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&got); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if got != want {
				t.Fatalf("id=%d balance=%d want %d", id, got, want)
			}
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("txMatRegistryLen=%d want 0", regLen)
		}
		if views := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.views"); views != 0 {
			t.Fatalf("post-c16 cow.views=%d want 0", views)
		}
		if activeCuts := w10_4_cowStatUint64(t, owner, "treedb.cache.cow.active_cuts"); activeCuts != baseActiveCuts {
			t.Fatalf("post-c16 cow.active_cuts=%d want %d", activeCuts, baseActiveCuts)
		}
	})
}

func BenchmarkW10_4_UpdateFromValuesLocked1024(b *testing.B) {
	_, _, _, db := w10_4_openNativeCOWDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 1024
	var insertSQL strings.Builder
	insertSQL.Grow(64 + nRows*32)
	insertSQL.WriteString(`INSERT INTO accounts (id, balance, note) VALUES `)
	ids := make([]int, nRows)
	deltas := make([]int64, nRows)
	for i := 0; i < nRows; i++ {
		if i > 0 {
			insertSQL.WriteByte(',')
		}
		fmt.Fprintf(&insertSQL, "(%d, 1000000, 'acct-%04d')", i+1, i+1)
		ids[i] = i + 1
		deltas[i] = 1
	}
	if _, err := db.ExecContext(ctx, insertSQL.String()); err != nil {
		b.Fatalf("seed INSERT: %v", err)
	}
	updateSQL := w10_4_buildUpdateFromValuesSQL("accounts", ids, deltas)

	// Warm caches/templates once before timing.
	txWarm, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := txWarm.ExecContext(ctx, updateSQL); err != nil {
		_ = txWarm.Rollback()
		b.Fatal(err)
	}
	if err := txWarm.Commit(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
		if err != nil {
			b.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, updateSQL); err != nil {
			_ = tx.Rollback()
			b.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW10_4_UpdateFromValuesRCDeltaRebase1024(b *testing.B) {
	_, _, _, db := w10_4_openNativeCOWDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 1024
	var insertSQL strings.Builder
	insertSQL.Grow(64 + nRows*32)
	insertSQL.WriteString(`INSERT INTO accounts (id, balance, note) VALUES `)
	ids := make([]int, nRows)
	deltas := make([]int64, nRows)
	for i := 0; i < nRows; i++ {
		if i > 0 {
			insertSQL.WriteByte(',')
		}
		fmt.Fprintf(&insertSQL, "(%d, 1000000, 'acct-%04d')", i+1, i+1)
		ids[i] = i + 1
		deltas[i] = 1
	}
	if _, err := db.ExecContext(ctx, insertSQL.String()); err != nil {
		b.Fatalf("seed INSERT: %v", err)
	}
	updateSQL := w10_4_buildUpdateFromValuesSQL("accounts", ids, deltas)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	// Warm caches/templates once before timing.
	txWarm, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := txWarm.ExecContext(ctx, updateSQL); err != nil {
		_ = txWarm.Rollback()
		b.Fatal(err)
	}
	if err := txWarm.Commit(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			b.Fatal(err)
		}
		if _, err := tx1.ExecContext(ctx, updateSQL); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		if _, err := tx2.ExecContext(ctx, updateSQL); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			b.Fatal(err)
		}
		// tx2 takes the full 1024-row commit-time conflict rebase path!
		if err := tx2.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
