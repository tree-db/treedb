package pgwire

import (
	"context"
	"testing"
	"time"

	tdbsql "treedb.dev/sql"
)

type w6c2CtxKey struct{}

// w6c2NonComparableCtx is a custom context.Context whose dynamic type is not
// comparable (slice field).
type w6c2NonComparableCtx struct {
	context.Context
	tags []string
}

// w6c2SneakyInterfaceCtx is a custom context.Context whose reflect.Type is
// statically comparable (interface field), yet comparing two values holding a
// slice panics at runtime unless guarded.
type w6c2SneakyInterfaceCtx struct {
	context.Context
	meta any
}

func w6c2NewTestConnHandler(dbName string) *connHandler {
	h := &connHandler{
		params: map[string]string{
			"database": dbName,
		},
		session: map[string]string{
			"application_name": "w6c2-init",
			"TimeZone":         "UTC",
		},
	}
	h.dbName = h.databaseName()
	_ = h.baseDatabaseCtx()
	return h
}

func TestW6C2_QueryContextCachingAndInvalidation(t *testing.T) {
	h := w6c2NewTestConnHandler("alpha")

	// 1. Steady-state lookup & setter work and reflect live SET/SHOW mutations.
	base := h.baseDatabaseCtx()
	qctx1 := h.queryContext(base)
	if got := tdbsql.DatabaseNameFromContext(qctx1); got != "alpha" {
		t.Fatalf("dbName = %q, want alpha", got)
	}
	if tdbsql.ImplicitBatchFromContext(qctx1) {
		t.Fatalf("expected ImplicitBatch=false initially")
	}
	lookup := tdbsql.SessionParamLookupFromContext(qctx1)
	setter := tdbsql.SessionParamSetterFromContext(qctx1)
	if lookup == nil || setter == nil {
		t.Fatalf("expected non-nil session lookup (%v) and setter (%v)", lookup != nil, setter != nil)
	}
	if v, ok := lookup("application_name"); !ok || v != "w6c2-init" {
		t.Fatalf("lookup(application_name) = (%q, %v), want (w6c2-init, true)", v, ok)
	}
	if _, err := setter("application_name", "w6c2-updated", false, false); err != nil {
		t.Fatalf("setter(application_name): %v", err)
	}
	// Cached context MUST reflect live session changes without rebuilding.
	qctx2 := h.queryContext(base)
	if qctx2 != qctx1 {
		t.Fatalf("expected cached queryContext reuse for identical parent/db/batch state")
	}
	if v, ok := tdbsql.SessionParamLookupFromContext(qctx2)("application_name"); !ok || v != "w6c2-updated" {
		t.Fatalf("live lookup after SET = (%q, %v), want (w6c2-updated, true)", v, ok)
	}

	// 2. Flipping inImplicitBatch toggles ImplicitBatchFromContext cleanly both ways.
	h.inImplicitBatch = true
	qctxBatch := h.queryContext(base)
	if !tdbsql.ImplicitBatchFromContext(qctxBatch) {
		t.Fatalf("expected ImplicitBatch=true when h.inImplicitBatch=true")
	}
	h.inImplicitBatch = false
	qctxNoBatch := h.queryContext(base)
	if tdbsql.ImplicitBatchFromContext(qctxNoBatch) {
		t.Fatalf("expected ImplicitBatch=false after flipping h.inImplicitBatch back to false")
	}

	// 3. Database switch invalidates cached context (both via h.dbName and h.params["database"]).
	h.dbName = "beta"
	qctxBeta := h.queryContext(base)
	if got := tdbsql.DatabaseNameFromContext(qctxBeta); got != "beta" {
		t.Fatalf("after dbName switch: got %q, want beta", got)
	}
	h.dbName = ""
	h.params["database"] = "gamma"
	qctxGamma := h.queryContext(base)
	if got := tdbsql.DatabaseNameFromContext(qctxGamma); got != "gamma" {
		t.Fatalf("after params[database] switch: got %q, want gamma", got)
	}

	// 4. Per-query cancel & timeout contexts propagate cancellation and deadlines cleanly.
	cancelParent, cancel := context.WithCancel(context.Background())
	qctxCancel := h.queryContext(cancelParent)
	if qctxCancel.Err() != nil {
		t.Fatalf("unexpected early cancellation: %v", qctxCancel.Err())
	}
	cancel()
	if qctxCancel.Err() != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", qctxCancel.Err())
	}

	timeoutParent, tcancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer tcancel()
	qctxTimeout := h.queryContext(timeoutParent)
	dl1, ok1 := timeoutParent.Deadline()
	dl2, ok2 := qctxTimeout.Deadline()
	if !ok1 || !ok2 || !dl1.Equal(dl2) {
		t.Fatalf("deadline mismatch: got (%v, %v), want (%v, %v)", dl2, ok2, dl1, ok1)
	}

	// 5. Non-comparable custom context.Context types MUST NOT panic even when called repeatedly.
	nc1 := w6c2NonComparableCtx{
		Context: context.WithValue(context.Background(), w6c2CtxKey{}, "nc-1"),
		tags:    []string{"a", "b"},
	}
	nc2 := w6c2NonComparableCtx{
		Context: context.WithValue(context.Background(), w6c2CtxKey{}, "nc-2"),
		tags:    []string{"c"},
	}
	for _, nc := range []context.Context{nc1, nc2, nc1} {
		got := h.queryContext(nc)
		if tdbsql.DatabaseNameFromContext(got) != "gamma" {
			t.Fatalf("non-comparable ctx dbName = %q, want gamma", tdbsql.DatabaseNameFromContext(got))
		}
		if got.Value(w6c2CtxKey{}) != nc.Value(w6c2CtxKey{}) {
			t.Fatalf("non-comparable ctx lost custom value")
		}
	}

	// Sneaky struct with interface field holding a slice (reflect.Type.Comparable()==true,
	// yet interface == panics at runtime if cached).
	s1 := w6c2SneakyInterfaceCtx{
		Context: context.WithValue(context.Background(), w6c2CtxKey{}, "sneaky-1"),
		meta:    []int{1, 2, 3},
	}
	s2 := w6c2SneakyInterfaceCtx{
		Context: context.WithValue(context.Background(), w6c2CtxKey{}, "sneaky-2"),
		meta:    []int{4, 5},
	}
	for _, sc := range []context.Context{s1, s2, s1} {
		got := h.queryContext(sc)
		if tdbsql.DatabaseNameFromContext(got) != "gamma" {
			t.Fatalf("sneaky interface ctx dbName = %q, want gamma", tdbsql.DatabaseNameFromContext(got))
		}
		if got.Value(w6c2CtxKey{}) != sc.Value(w6c2CtxKey{}) {
			t.Fatalf("sneaky interface ctx lost custom value")
		}
	}

	// context.WithoutCancel wrapping a non-comparable context must also never panic.
	wo1 := context.WithoutCancel(nc1)
	wo2 := context.WithoutCancel(nc2)
	for _, wc := range []context.Context{wo1, wo2, wo1} {
		got := h.queryContext(wc)
		if tdbsql.DatabaseNameFromContext(got) != "gamma" {
			t.Fatalf("WithoutCancel(non-comparable) dbName = %q, want gamma", tdbsql.DatabaseNameFromContext(got))
		}
	}

	// 6. Active per-statement context fast path + endActiveCtx cleanup.
	h.dbName = "delta"
	h.inImplicitBatch = false
	actCtx, actCancel := h.beginActiveCtx()
	gotAct := h.queryContext(actCtx)
	if gotAct != actCtx {
		t.Fatalf("expected activeCtx fast path to return actCtx directly")
	}
	if tdbsql.DatabaseNameFromContext(gotAct) != "delta" || tdbsql.ImplicitBatchFromContext(gotAct) {
		t.Fatalf("activeCtx mismatch: db=%q implicit=%v", tdbsql.DatabaseNameFromContext(gotAct), tdbsql.ImplicitBatchFromContext(gotAct))
	}
	// Flip inImplicitBatch mid-activeCtx (multi-statement simple query scenario).
	h.inImplicitBatch = true
	gotActBatch := h.queryContext(actCtx)
	if !tdbsql.ImplicitBatchFromContext(gotActBatch) {
		t.Fatalf("expected ImplicitBatch=true after flip on activeCtx")
	}
	h.endActiveCtx(actCancel)
	if h.activeCancel != nil {
		t.Fatalf("expected activeCancel to be nil after endActiveCtx")
	}
	if actCtx.Err() != nil {
		t.Fatalf("expected reusable actCtx to stay live after normal endActiveCtx, got %v", actCtx.Err())
	}
	// Next statement reuses actCtx; cancelActiveQuery while active cancels it.
	actCtx2, actCancel2 := h.beginActiveCtx()
	if actCtx2 != actCtx {
		t.Fatalf("expected beginActiveCtx to reuse live connection-scoped context")
	}
	h.cancelActiveQuery()
	if actCtx2.Err() != context.Canceled {
		t.Fatalf("expected actCtx to be canceled after cancelActiveQuery while active, got %v", actCtx2.Err())
	}
	h.endActiveCtx(actCancel2)
	h.resetReusableCancelSlots()
}

func TestW6C2_QueryContextZeroAllocs(t *testing.T) {
	h := w6c2NewTestConnHandler("benchdb")
	base := h.baseDatabaseCtx()
	bg := context.Background()

	// Warm caches once.
	_ = h.queryContext(base)
	_ = h.queryContext(bg)

	if allocs := testing.AllocsPerRun(100, func() {
		w6c2BenchCtxSink = h.queryContext(base)
	}); allocs != 0 {
		t.Fatalf("queryContext(baseDatabaseCtx) allocs = %v, want 0", allocs)
	}

	h.inImplicitBatch = true
	if allocs := testing.AllocsPerRun(100, func() {
		w6c2BenchCtxSink = h.queryContext(base)
	}); allocs != 0 {
		t.Fatalf("queryContext(baseDatabaseCtx, implicitBatch=true) allocs = %v, want 0", allocs)
	}

	h.inImplicitBatch = false
	_ = h.queryContext(bg)
	if allocs := testing.AllocsPerRun(100, func() {
		w6c2BenchCtxSink = h.queryContext(bg)
	}); allocs != 0 {
		t.Fatalf("queryContext(Background) allocs = %v, want 0", allocs)
	}

	actCtx, actCancel := h.beginActiveCtx()
	defer h.endActiveCtx(actCancel)
	if allocs := testing.AllocsPerRun(100, func() {
		w6c2BenchCtxSink = h.queryContext(actCtx)
	}); allocs != 0 {
		t.Fatalf("queryContext(activeCtx) allocs = %v, want 0", allocs)
	}
}

var w6c2BenchCtxSink context.Context

func BenchmarkPGWireQueryContext(b *testing.B) {
	b.Run("BaseDatabaseCtx", func(b *testing.B) {
		h := w6c2NewTestConnHandler("benchdb")
		h.inImplicitBatch = true
		base := h.baseDatabaseCtx()
		_ = h.queryContext(base)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w6c2BenchCtxSink = h.queryContext(base)
		}
	})

	b.Run("BackgroundParent", func(b *testing.B) {
		h := w6c2NewTestConnHandler("benchdb")
		h.inImplicitBatch = false
		bg := context.Background()
		_ = h.queryContext(bg)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w6c2BenchCtxSink = h.queryContext(bg)
		}
	})

	b.Run("ActiveCancelCtx", func(b *testing.B) {
		h := w6c2NewTestConnHandler("benchdb")
		h.inImplicitBatch = false
		actCtx, actCancel := h.beginActiveCtx()
		defer h.endActiveCtx(actCancel)
		_ = h.queryContext(actCtx)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			w6c2BenchCtxSink = h.queryContext(actCtx)
		}
	})
}
