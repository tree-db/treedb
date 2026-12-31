package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"
)

func w39_3_overwriteExec(t *testing.T, sess *DirectSession, sqlText string) (int64, error) {
	t.Helper()
	buf := []byte(sqlText)
	ephemeral := unsafe.String(&buf[0], len(buf))
	n, err := sess.ExecDirect(context.Background(), ephemeral, nil, nil)
	for i := range buf {
		buf[i] = 'X'
	}
	runtime.KeepAlive(buf)
	return n, err
}

func TestW39_3_StartsWithInsertKeyword(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"INSERT INTO t VALUES (1)", true},
		{"  \t\r\ninsert\tINTO t VALUES (1)", true},
		{"InSeRt\nINTO t VALUES (1)", true},
		{"INSERT\r\nINTO t VALUES (1)", true},
		{"INSERT(x)", false},
		{"INSERTED INTO t", false},
		{"INSERT", false},
		{"INSERT ", true},
		{"-- comment\nINSERT INTO t VALUES (1)", false},
		{"/* c */ INSERT INTO t VALUES (1)", false},
		{"UPDATE t SET x = 1", false},
		{"SELECT 1", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := startsWithInsertKeyword(tc.in); got != tc.want {
			t.Fatalf("startsWithInsertKeyword(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestW39_3_DirectSessionLargePlainInsertAndNonPlainZeroClone(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()
	ctx := context.Background()

	// (a) Large plain INSERT with BIGSERIAL + string + int columns.
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w39_plain (
			id BIGSERIAL PRIMARY KEY,
			name TEXT,
			score BIGINT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE w39_plain: %v", err)
	}
	const nPlain = 220
	var plainSB strings.Builder
	plainSB.WriteString("INSERT INTO w39_plain (name, score) VALUES ")
	for i := 0; i < nPlain; i++ {
		if i > 0 {
			plainSB.WriteString(", ")
		}
		fmt.Fprintf(&plainSB, "('row_%04d_payload_data', %d)", i, i*3)
	}
	if plainSB.Len() <= maxAutoParamSQLLen {
		t.Fatalf("expected large plain INSERT > %d bytes, got %d", maxAutoParamSQLLen, plainSB.Len())
	}
	if n, err := w39_3_overwriteExec(t, sess, plainSB.String()); err != nil || n != nPlain {
		t.Fatalf("plain INSERT: n=%d err=%v", n, err)
	}
	// Trigger a second INSERT to ensure serialSeqMap/serialSeqFastMap retained cloned keys.
	if n, err := w39_3_overwriteExec(t, sess, "INSERT INTO w39_plain (name, score) VALUES ('tail', 999)"); err != nil || n != 1 {
		t.Fatalf("plain INSERT tail: n=%d err=%v", n, err)
	}
	rows, err := sess.openDriverRows(ctx, "SELECT id, name, score FROM w39_plain ORDER BY id", nil, nil)
	if err != nil {
		t.Fatalf("SELECT w39_plain: %v", err)
	}
	count := 0
	rowSlice := make([]driver.Value, 3)
	for {
		if err := rows.Next(rowSlice); err != nil {
			break
		}
		count++
		id := rowSlice[0].(int64)
		name := rowSlice[1].(string)
		score := rowSlice[2].(int64)
		if strings.Contains(name, "XXX") {
			t.Fatalf("corrupted name at id=%d: %q", id, name)
		}
		if count <= nPlain {
			wantName := fmt.Sprintf("row_%04d_payload_data", count-1)
			wantScore := int64((count - 1) * 3)
			if id != int64(count) || name != wantName || score != wantScore {
				t.Fatalf("row %d mismatch: got (%d,%q,%d) want (%d,%q,%d)", count, id, name, score, count, wantName, wantScore)
			}
		} else if id != int64(nPlain+1) || name != "tail" || score != 999 {
			t.Fatalf("tail row mismatch: got (%d,%q,%d)", id, name, score)
		}
	}
	_ = rows.Close()
	if count != nPlain+1 {
		t.Fatalf("w39_plain row count=%d want=%d", count, nPlain+1)
	}

	// Verify lockSerialSeqEntry defensively clones cold-miss key strings.
	tblBuf := []byte("w39_seq_tbl_probe")
	colBuf := []byte("w39_seq_col_probe")
	key := serialSeqKey{
		dbID:   "w39_probe_db",
		table:  unsafe.String(&tblBuf[0], len(tblBuf)),
		column: unsafe.String(&colBuf[0], len(colBuf)),
	}
	ent := lockSerialSeqEntry(key)
	ent.mu.Unlock()
	for i := range tblBuf {
		tblBuf[i] = 'X'
	}
	for i := range colBuf {
		colBuf[i] = 'X'
	}
	runtime.KeepAlive(tblBuf)
	runtime.KeepAlive(colBuf)
	wantKey := serialSeqKey{dbID: "w39_probe_db", table: "w39_seq_tbl_probe", column: "w39_seq_col_probe"}
	if v, ok := serialSeqFastMap.Load(wantKey); !ok || v.(*serialSeqEntry) != ent {
		t.Fatalf("serialSeqFastMap lost owned key after source buffer overwrite: ok=%v", ok)
	}
	evictSerialSeqEntry(wantKey)

	// (b) Large UPDATE ... FROM (VALUES ...) under READ COMMITTED concurrent modification forcing rebase.
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w39_upd (
			id BIGINT PRIMARY KEY,
			v BIGINT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE w39_upd: %v", err)
	}
	var seedSB strings.Builder
	seedSB.WriteString("INSERT INTO w39_upd (id, v) VALUES ")
	const nUpdRows = 160
	for i := 0; i < nUpdRows; i++ {
		if i > 0 {
			seedSB.WriteString(", ")
		}
		fmt.Fprintf(&seedSB, "(%d, 0)", i+1)
	}
	if _, err := w39_3_overwriteExec(t, sess, seedSB.String()); err != nil {
		t.Fatalf("seed w39_upd: %v", err)
	}
	var updSB strings.Builder
	updSB.WriteString("UPDATE w39_upd SET v = w39_upd.v + src.d FROM (VALUES ")
	for i := 0; i < nUpdRows; i++ {
		if i > 0 {
			updSB.WriteString(", ")
		}
		fmt.Fprintf(&updSB, "(%d, %d)", i+1, 1)
	}
	// Pad beyond maxAutoParamSQLLen.
	updSB.WriteString(") AS src(sid, d) WHERE w39_upd.id = src.sid")
	updSB.WriteString(strings.Repeat(" ", maxAutoParamSQLLen))
	updSQL := updSB.String()
	const nWorkers = 4
	const nIters = 4
	var wg sync.WaitGroup
	errCh := make(chan error, nWorkers)
	for w := 0; w < nWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ws, err := conn.OpenDirectSession()
			if err != nil {
				errCh <- err
				return
			}
			defer ws.Close()
			for it := 0; it < nIters; it++ {
				if err := ws.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
					errCh <- err
					return
				}
				buf := []byte(updSQL)
				ephemeral := unsafe.String(&buf[0], len(buf))
				if _, err := ws.ExecDirect(ctx, ephemeral, nil, nil); err != nil {
					_ = ws.Rollback()
					errCh <- err
					return
				}
				for i := range buf {
					buf[i] = 'X'
				}
				runtime.KeepAlive(buf)
				if err := ws.Commit(); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RC update failed: %v", err)
	}
	uRows, err := sess.openDriverRows(ctx, "SELECT SUM(v) FROM w39_upd", nil, nil)
	if err != nil {
		t.Fatalf("SELECT SUM(v): %v", err)
	}
	sumRow := make([]driver.Value, 1)
	if err := uRows.Next(sumRow); err != nil {
		_ = uRows.Close()
		t.Fatalf("Next SUM(v): %v", err)
	}
	_ = uRows.Close()
	wantSum := int64(nUpdRows * nWorkers * nIters)
	if got := sumRow[0].(int64); got != wantSum {
		t.Fatalf("w39_upd SUM(v)=%d want=%d", got, wantSum)
	}

	// (c) Large INSERT ... ON CONFLICT and INSERT ... RETURNING with overwritten buffers.
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w39_oc (
			id BIGINT PRIMARY KEY,
			label TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE w39_oc: %v", err)
	}
	var ocSB strings.Builder
	ocSB.WriteString("INSERT INTO w39_oc (id, label) VALUES ")
	for i := 0; i < 160; i++ {
		if i > 0 {
			ocSB.WriteString(", ")
		}
		fmt.Fprintf(&ocSB, "(%d, 'oc_%04d')", i+1, i)
	}
	ocSB.WriteString(" ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label")
	ocSB.WriteString(strings.Repeat(" ", maxAutoParamSQLLen))
	if n, err := w39_3_overwriteExec(t, sess, ocSB.String()); err != nil || n != 160 {
		t.Fatalf("ON CONFLICT insert: n=%d err=%v", n, err)
	}
	var retSB strings.Builder
	retSB.WriteString("INSERT INTO w39_oc (id, label) VALUES ")
	for i := 160; i < 200; i++ {
		if i > 160 {
			retSB.WriteString(", ")
		}
		fmt.Fprintf(&retSB, "(%d, 'ret_%04d')", i+1, i)
	}
	retSB.WriteString(" RETURNING id")
	retSB.WriteString(strings.Repeat(" ", maxAutoParamSQLLen))
	if _, err := w39_3_overwriteExec(t, sess, retSB.String()); err != nil {
		t.Fatalf("RETURNING insert: %v", err)
	}
	ocRows, err := sess.openDriverRows(ctx, "SELECT id, label FROM w39_oc ORDER BY id", nil, nil)
	if err != nil {
		t.Fatalf("SELECT w39_oc: %v", err)
	}
	ocCount := 0
	ocVal := make([]driver.Value, 2)
	for ocRows.Next(ocVal) == nil {
		ocCount++
		lbl := ocVal[1].(string)
		if strings.Contains(lbl, "XXX") {
			t.Fatalf("corrupted w39_oc label at id=%v: %q", ocVal[0], lbl)
		}
	}
	_ = ocRows.Close()
	if ocCount != 200 {
		t.Fatalf("w39_oc count=%d want=200", ocCount)
	}
}

func TestW39_3_LargePlainInsertAvoidsQueryClone(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()
	ctx := context.Background()

	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w39_noclone (
			id BIGINT PRIMARY KEY,
			name TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE w39_noclone: %v", err)
	}
	const padBytes = 512 << 10
	pad := string(bytes.Repeat([]byte{' '}, padBytes))
	var nextID int64
	// Warm up table/cache/pools once.
	nextID++
	warmSQL := fmt.Sprintf("INSERT INTO w39_noclone (id, name) VALUES (%d, 'a')%s", nextID, pad)
	if _, err := sess.ExecDirect(ctx, warmSQL, nil, nil); err != nil {
		t.Fatalf("warmup INSERT: %v", err)
	}
	// Measure prebuilt SQL strings directly to isolate ExecDirect allocs.
	queries := make([]string, 4)
	for i := range queries {
		nextID++
		queries[i] = fmt.Sprintf("INSERT INTO w39_noclone (id, name) VALUES (%d, 'a')%s", nextID, pad)
	}
	var memBefore, memAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memBefore)
	for i, q := range queries {
		if _, err := sess.ExecDirect(ctx, q, nil, nil); err != nil {
			t.Fatalf("ExecDirect[%d]: %v", i, err)
		}
	}
	runtime.ReadMemStats(&memAfter)
	perCallBytes := (memAfter.TotalAlloc - memBefore.TotalAlloc) / uint64(len(queries))
	if perCallBytes >= padBytes {
		t.Fatalf("expected large plain INSERT to avoid cloning %d-byte queryStr, got %d alloc bytes/call", padBytes, perCallBytes)
	}
	t.Logf("large plain INSERT (%d B SQL) allocated %d B/call (no queryStr clone)", len(queries[0]), perCallBytes)
}
