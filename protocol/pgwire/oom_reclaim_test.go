package pgwire

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"slices"
	"testing"

	"treedb.dev/query"
)

type oomOrderConnector struct {
	onRollback func()
}

func (c *oomOrderConnector) Connect(context.Context) (driver.Conn, error) {
	return &oomOrderConn{onRollback: c.onRollback}, nil
}

func (c *oomOrderConnector) Driver() driver.Driver { return nil }

type oomOrderConn struct {
	onRollback func()
}

func (c *oomOrderConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *oomOrderConn) Close() error                        { return nil }
func (c *oomOrderConn) Begin() (driver.Tx, error)           { return &oomOrderTx{onRollback: c.onRollback}, nil }

type oomOrderTx struct {
	onRollback func()
}

func (t *oomOrderTx) Commit() error { return nil }
func (t *oomOrderTx) Rollback() error {
	if t.onRollback != nil {
		t.onRollback()
	}
	return nil
}

func newOOMOrderTestTx(t *testing.T, onRollback func()) *stdsql.Tx {
	t.Helper()
	db := stdsql.OpenDB(&oomOrderConnector{onRollback: onRollback})
	t.Cleanup(func() { _ = db.Close() })
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin: %v", err)
	}
	return tx
}

func newOOMTestConnHandler(srv *Server, buf *bytes.Buffer) *connHandler {
	return &connHandler{
		srv:     srv,
		wc:      newWireConn(buf, DefaultMaxFrameBytes),
		txState: 'I',
		portals: make(map[string]*portal),
	}
}

func TestPGWire_FailExtended_ReclaimAfterPortalAndImplicitTxCleanup(t *testing.T) {
	var events []string
	srv := New(nil, Config{MaxConcurrentQueries: 2})
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return 16 << 30 }
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 1 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() {
		events = append(events, "reclaim")
	}

	var wire bytes.Buffer
	ch := newOOMTestConnHandler(srv, &wire)
	ch.implicitTx = newOOMOrderTestTx(t, func() {
		events = append(events, "rollback_implicit_tx")
	})
	ch.inImplicitBatch = true
	ch.portals["p1"] = &portal{
		name: "p1",
		rowCancel: func() {
			events = append(events, "close_portal")
		},
	}

	if err := ch.failExtended(query.ErrMemoryLimitExceeded); err != nil {
		t.Fatalf("failExtended: %v", err)
	}
	want := []string{"close_portal", "rollback_implicit_tx", "reclaim"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if ch.inImplicitBatch {
		t.Fatal("expected inImplicitBatch to be cleared")
	}
	if ch.implicitTx != nil {
		t.Fatal("expected implicitTx to be cleared")
	}
	if len(ch.portals) != 0 {
		t.Fatalf("expected portals cleared, got %d", len(ch.portals))
	}
	if srv.hasPendingOOM() {
		t.Fatal("expected pending OOM to be cleared after forced reclaim")
	}
	if wire.Len() == 0 || wire.Bytes()[0] != 'E' {
		t.Fatalf("expected ErrorResponse written, got %q", wire.Bytes())
	}
}

func TestPGWire_FailSimple_ReclaimAfterInheritedImplicitTxRollback(t *testing.T) {
	var events []string
	srv := New(nil, Config{MaxConcurrentQueries: 2})
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return 16 << 30 }
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 1 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() {
		events = append(events, "reclaim")
	}

	var wire bytes.Buffer
	ch := newOOMTestConnHandler(srv, &wire)
	ch.implicitTx = newOOMOrderTestTx(t, func() {
		events = append(events, "rollback_implicit_tx")
	})
	ch.portals["p1"] = &portal{
		name: "p1",
		rowCancel: func() {
			events = append(events, "close_portal")
		},
	}

	if err := ch.failSimple(query.ErrMemoryLimitExceeded); err != nil {
		t.Fatalf("failSimple: %v", err)
	}
	want := []string{"close_portal", "rollback_implicit_tx", "reclaim"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	if ch.implicitTx != nil {
		t.Fatal("expected implicitTx to be cleared")
	}
	if srv.hasPendingOOM() {
		t.Fatal("expected pending OOM to be cleared after forced reclaim")
	}
	if wire.Len() == 0 || wire.Bytes()[0] != 'E' {
		t.Fatalf("expected ErrorResponse written, got %q", wire.Bytes())
	}
}

func TestPGWire_UncappedAdmission_OOMTriggersForcedReclaim(t *testing.T) {
	srv := New(nil, Config{MaxConcurrentQueries: -1})
	if srv.admission != nil {
		t.Fatalf("expected nil admission gate when MaxConcurrentQueries=-1")
	}
	if srv.pressureReclaimer == nil {
		t.Fatal("expected non-nil Server.pressureReclaimer even when admission is uncapped")
	}

	reclaims := 0
	srv.pressureReclaimer.memLimitFn = func() int64 { return 16 << 30 } // explicit GOMEMLIMIT
	srv.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 2 << 30, true }
	srv.pressureReclaimer.minInterval = 0
	srv.pressureReclaimer.reclaimFn = func() { reclaims++ }

	var wire bytes.Buffer
	ch := newOOMTestConnHandler(srv, &wire)
	if err := ch.failSimple(query.ErrMemoryLimitExceeded); err != nil {
		t.Fatalf("failSimple: %v", err)
	}
	if reclaims != 1 || srv.hasPendingOOM() {
		t.Fatalf("after failSimple: reclaims=%d pendingOOM=%v, want (1, false)", reclaims, srv.hasPendingOOM())
	}

	if err := ch.failExtended(query.ErrMemoryLimitExceeded); err != nil {
		t.Fatalf("failExtended: %v", err)
	}
	if reclaims != 2 || srv.hasPendingOOM() {
		t.Fatalf("after failExtended: reclaims=%d pendingOOM=%v, want (2, false)", reclaims, srv.hasPendingOOM())
	}
}

func TestPGWire_CappedAdmission_NoSplitBrainWithServerOOMState(t *testing.T) {
	srv := New(nil, Config{MaxConcurrentQueries: 2})
	if srv.admission == nil {
		t.Fatal("expected non-nil admission gate when MaxConcurrentQueries=2")
	}
	if srv.pressureReclaimer != nil {
		t.Fatal("expected nil Server.pressureReclaimer when admission gate owns reclaim state")
	}

	reclaims := 0
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return 16 << 30 }
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 1 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() { reclaims++ }

	// Marking OOM directly on admission must be visible through Server.
	srv.admission.markOOMPressure()
	if !srv.hasPendingOOM() || !srv.admission.hasPendingOOM() {
		t.Fatalf("expected pending OOM visible on both Server (%v) and admission (%v)", srv.hasPendingOOM(), srv.admission.hasPendingOOM())
	}
	if srv.oomPressureSeq.Load() != 0 || srv.oomHandledSeq.Load() != 0 {
		t.Fatalf("expected Server fallback seqs untouched, got pressure=%d handled=%d", srv.oomPressureSeq.Load(), srv.oomHandledSeq.Load())
	}

	// Reclaiming via Server delegates to admission and clears both views.
	if !srv.reclaimPendingOrPressure() || reclaims != 1 {
		t.Fatalf("reclaimPendingOrPressure: reclaims=%d, want 1", reclaims)
	}
	if srv.hasPendingOOM() || srv.admission.hasPendingOOM() {
		t.Fatalf("expected pending OOM cleared on both Server (%v) and admission (%v)", srv.hasPendingOOM(), srv.admission.hasPendingOOM())
	}

	// noteMemoryLimitError advances admission's sequences rather than Server's.
	beforeSeq := srv.admission.oomPressureSeq.Load()
	var wire bytes.Buffer
	ch := newOOMTestConnHandler(srv, &wire)
	ch.noteMemoryLimitError()
	if srv.admission.oomPressureSeq.Load() != beforeSeq+1 {
		t.Fatalf("admission.oomPressureSeq = %d, want %d", srv.admission.oomPressureSeq.Load(), beforeSeq+1)
	}
	if srv.admission.oomHandledSeq.Load() != beforeSeq+1 {
		t.Fatalf("admission.oomHandledSeq = %d, want %d", srv.admission.oomHandledSeq.Load(), beforeSeq+1)
	}
	if reclaims != 2 {
		t.Fatalf("reclaims = %d, want 2", reclaims)
	}
	if srv.oomPressureSeq.Load() != 0 || srv.oomHandledSeq.Load() != 0 {
		t.Fatalf("expected Server fallback seqs still untouched, got pressure=%d handled=%d", srv.oomPressureSeq.Load(), srv.oomHandledSeq.Load())
	}
}
