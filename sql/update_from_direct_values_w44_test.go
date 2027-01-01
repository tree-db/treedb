package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"
)

func TestW44_2489_DirectValuesWorkerScratchReuseAndClear(t *testing.T) {
	// Drain any pre-existing pooled entries so assertions are deterministic.
	var drained []*directValuesWorkerScratch
	for {
		ws := directValuesWorkerScratchPool.Get().(*directValuesWorkerScratch)
		if ws.ids == nil && ws.docs == nil && ws.idxs == nil {
			break
		}
		drained = append(drained, ws)
	}
	defer func() {
		for _, ws := range drained {
			directValuesWorkerScratchPool.Put(ws)
		}
	}()

	// Empty/nil handling must be safe and not panic.
	putDirectValuesWorkerScratch(nil)
	emptyWS := &directValuesWorkerScratch{}
	putDirectValuesWorkerScratch(emptyWS)
	if emptyWS.ids != nil || emptyWS.docs != nil || emptyWS.idxs != nil {
		t.Fatalf("expected nil slices on empty scratch, got %+v", emptyWS)
	}

	ws := getDirectValuesWorkerScratch(8)
	if cap(ws.ids) < 8 || cap(ws.docs) < 8 || cap(ws.idxs) < 8 {
		t.Fatalf("unexpected caps: ids=%d docs=%d idxs=%d", cap(ws.ids), cap(ws.docs), cap(ws.idxs))
	}
	// Put an empty-length non-nil scratch back and ensure clear on [:0] succeeds.
	putDirectValuesWorkerScratch(ws)

	// Re-acquire, populate live prefix, also seed a sentinel past len to prove
	// only [:len] is cleared while capacity is preserved.
	ws = getDirectValuesWorkerScratch(8)
	idsBack := ws.ids[:cap(ws.ids)]
	docsBack := ws.docs[:cap(ws.docs)]
	idCap, docsCap, idxsCap := cap(ws.ids), cap(ws.docs), cap(ws.idxs)

	sentinelID := []byte("past-len-id")
	sentinelDoc := []byte("past-len-doc")
	for i := 0; i < 3; i++ {
		ws.ids = append(ws.ids, []byte(fmt.Sprintf("id-%d", i)))
		ws.docs = append(ws.docs, []byte(fmt.Sprintf("doc-%d", i)))
		ws.idxs = append(ws.idxs, 100+i)
	}
	idsBack[3] = sentinelID
	docsBack[3] = sentinelDoc

	putDirectValuesWorkerScratch(ws)

	// Verify live prefix was cleared and truncated to 0, while slot 3 was not touched.
	if len(ws.ids) != 0 || len(ws.docs) != 0 || len(ws.idxs) != 0 {
		t.Fatalf("expected zero lengths after put: ids=%d docs=%d idxs=%d", len(ws.ids), len(ws.docs), len(ws.idxs))
	}
	if cap(ws.ids) != idCap || cap(ws.docs) != docsCap || cap(ws.idxs) != idxsCap {
		t.Fatalf("expected capacities preserved: ids=%d/%d docs=%d/%d idxs=%d/%d",
			cap(ws.ids), idCap, cap(ws.docs), docsCap, cap(ws.idxs), idxsCap)
	}
	for i := 0; i < 3; i++ {
		if idsBack[i] != nil {
			t.Fatalf("expected ids[%d] cleared to nil, got %q", i, idsBack[i])
		}
		if docsBack[i] != nil {
			t.Fatalf("expected docs[%d] cleared to nil, got %q", i, docsBack[i])
		}
	}
	if len(idsBack[3]) != len(sentinelID) || string(idsBack[3]) != string(sentinelID) {
		t.Fatalf("expected past-len ids[3] untouched, got %q", idsBack[3])
	}
	if len(docsBack[3]) != len(sentinelDoc) || string(docsBack[3]) != string(sentinelDoc) {
		t.Fatalf("expected past-len docs[3] untouched, got %q", docsBack[3])
	}
	// Clear our synthetic sentinels before leaving the pool.
	idsBack[3] = nil
	docsBack[3] = nil

	// Next get must reuse the exact same backing arrays.
	reused := getDirectValuesWorkerScratch(4)
	if reused != ws {
		t.Logf("sync.Pool returned a different instance (allowed under GC/P migration)")
	} else {
		if cap(reused.ids) != idCap || cap(reused.docs) != docsCap || cap(reused.idxs) != idxsCap {
			t.Fatalf("reused capacities changed: ids=%d docs=%d idxs=%d", cap(reused.ids), cap(reused.docs), cap(reused.idxs))
		}
		if &reused.ids[:1][0] != &idsBack[0] || &reused.docs[:1][0] != &docsBack[0] {
			t.Fatal("expected reused backing arrays for ids and docs")
		}
	}
	putDirectValuesWorkerScratch(reused)
}

func TestW44_2489_DirectValuesWorkerScratchDropsOversized(t *testing.T) {
	// All oversized: every slice must be dropped (nil) and struct not retained.
	over := getDirectValuesWorkerScratch(maxPooledDirectValuesWorkerCap + 1)
	if cap(over.ids) <= maxPooledDirectValuesWorkerCap || cap(over.docs) <= maxPooledDirectValuesWorkerCap || cap(over.idxs) <= maxPooledDirectValuesWorkerCap {
		t.Fatalf("expected oversized capacities > %d, got ids=%d docs=%d idxs=%d",
			maxPooledDirectValuesWorkerCap, cap(over.ids), cap(over.docs), cap(over.idxs))
	}
	over.ids = append(over.ids, []byte("x"))
	over.docs = append(over.docs, []byte("y"))
	over.idxs = append(over.idxs, 7)

	putDirectValuesWorkerScratch(over)
	if over.ids != nil || over.docs != nil || over.idxs != nil {
		t.Fatalf("expected all oversized slices dropped to nil, got ids=%v docs=%v idxs=%v",
			over.ids != nil, over.docs != nil, over.idxs != nil)
	}

	// Mixed: only oversized slice dropped; small slices cleared/truncated and retained.
	mixed := &directValuesWorkerScratch{
		ids:  make([][]byte, 1, maxPooledDirectValuesWorkerCap+10),
		docs: make([][]byte, 1, 16),
		idxs: make([]int, 1, 16),
	}
	mixed.ids[0] = []byte("big")
	mixed.docs[0] = []byte("small")
	mixed.idxs[0] = 42
	docsBack := mixed.docs[:1]

	putDirectValuesWorkerScratch(mixed)
	if mixed.ids != nil {
		t.Fatal("expected oversized ids dropped to nil")
	}
	if mixed.docs == nil || cap(mixed.docs) != 16 || len(mixed.docs) != 0 {
		t.Fatalf("expected docs retained with len=0 cap=16, got len=%d cap=%d nil=%v",
			len(mixed.docs), cap(mixed.docs), mixed.docs == nil)
	}
	if docsBack[0] != nil {
		t.Fatalf("expected docs[0] cleared to nil, got %q", docsBack[0])
	}
	if mixed.idxs == nil || cap(mixed.idxs) != 16 || len(mixed.idxs) != 0 {
		t.Fatalf("expected idxs retained with len=0 cap=16, got len=%d cap=%d nil=%v",
			len(mixed.idxs), cap(mixed.idxs), mixed.idxs == nil)
	}
	// Clean up by dropping remaining slices via direct niling? Actually fine to leave in pool.
}

func TestW44_2489_ParallelUpdateFromDirectValuesRaceSafe(t *testing.T) {
	requireMultiCPUForParallelTest(t)
	ctx := context.Background()
	_, _, _, db := w10_4_openNativeCOWDB(t)
	const nRows = 1600 // >= collections.SortedBatchParallelMinIDs

	execW40_1Must(t, db, ctx, "CREATE TABLE w44_par (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")

	var ins strings.Builder
	ins.WriteString("INSERT INTO w44_par (id, b) VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, 0)", i)
	}
	execW40_1Must(t, db, ctx, ins.String())

	var upd strings.Builder
	upd.WriteString("UPDATE w44_par SET b = b + v.d FROM (VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			upd.WriteByte(',')
		}
		fmt.Fprintf(&upd, "(%d, 2)", i)
	}
	upd.WriteString(") AS v(vid, d) WHERE w44_par.id = v.vid AND w44_par.b >= 0")
	updSQL := upd.String()

	beforeBatches := sortedBatchParallelBatches.Load()
	for iter := 0; iter < 4; iter++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("iter %d BeginTx: %v", iter, err)
		}
		res, err := tx.ExecContext(ctx, updSQL)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("iter %d ExecContext: %v", iter, err)
		}
		if aff, _ := res.RowsAffected(); aff != nRows {
			_ = tx.Rollback()
			t.Fatalf("iter %d aff=%d, want %d", iter, aff, nRows)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("iter %d Commit: %v", iter, err)
		}
	}
	if got := sortedBatchParallelBatches.Load(); got <= beforeBatches {
		t.Fatalf("expected parallel sorted-batch path to execute: before=%d after=%d", beforeBatches, got)
	}

	var cnt, sum int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), SUM(b) FROM w44_par").Scan(&cnt, &sum); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if cnt != nRows || sum != nRows*8 {
		t.Fatalf("got (cnt=%d, sum=%d), want (%d, %d)", cnt, sum, nRows, nRows*8)
	}
}
