package collections

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const collCancelSLABudget = 250 * time.Millisecond

type collCancelSLACountingContext struct {
	context.Context
	cancel         context.CancelFunc
	cancelOnCheck  int64
	checks         atomic.Int64
	canceled       atomic.Bool
	cancelOnce     sync.Once
	cancelTimeNano atomic.Int64
}

func collCancelSLANewMidFlightContext(parent context.Context, cancelOnCheck int64) (*collCancelSLACountingContext, context.CancelFunc) {
	base, cancel := context.WithCancel(parent)
	ctx := &collCancelSLACountingContext{
		Context:       base,
		cancel:        cancel,
		cancelOnCheck: cancelOnCheck,
	}
	return ctx, cancel
}

func (c *collCancelSLACountingContext) maybeCancel() {
	if c.checks.Add(1) >= c.cancelOnCheck {
		c.cancelOnce.Do(func() {
			c.cancelTimeNano.Store(time.Now().UnixNano())
			c.canceled.Store(true)
			c.cancel()
		})
	}
}

func (c *collCancelSLACountingContext) Done() <-chan struct{} {
	c.maybeCancel()
	return c.Context.Done()
}

func (c *collCancelSLACountingContext) Err() error {
	c.maybeCancel()
	return c.Context.Err()
}

func (c *collCancelSLACountingContext) cancelDuration() time.Duration {
	ts := c.cancelTimeNano.Load()
	if ts == 0 {
		return 0
	}
	return time.Since(time.Unix(0, ts))
}

func collCancelSLAPopulateTextV2Collection(t *testing.T) (*CollectionManager, *Collection) {
	t.Helper()
	d := openTextV2TestDB(t, t.TempDir(), false)
	t.Cleanup(func() { _ = d.Close() })

	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  []TextIndexField{{Field: "body"}},
	}

	const (
		totalDocs  = 600
		deleteDocs = 150
	)
	ids := make([][]byte, totalDocs)
	docs := make([][]byte, totalDocs)
	for i := 0; i < totalDocs; i++ {
		ids[i] = []byte(fmt.Sprintf("doc-%05d", i))
		var b strings.Builder
		b.WriteString(`{"body":"`)
		for tok := 0; tok < 12; tok++ {
			if tok > 0 {
				b.WriteByte(' ')
			}
			fmt.Fprintf(&b, "term_%03d_%02d shared_%02d", (i+tok*7)%311, tok, i%19)
		}
		b.WriteString(`"}`)
		docs[i] = []byte(b.String())
	}

	col := createTextSearchCollection2627(t, d, "docs", def, ids, docs)

	// Delete a slice of documents so the text_v2 index carries real tombstone
	// and posting-block maintenance debt (preventing AllowZeroDebtFastSkip).
	for i := 0; i < deleteDocs; i++ {
		if err := col.Delete(ids[i]); err != nil {
			t.Fatalf("Delete(%q): %v", ids[i], err)
		}
	}

	mgr := NewCollectionManager(d)
	return mgr, col
}

func TestCollectionsBudget_MaintainTextIndexesCancelSLA(t *testing.T) {
	mgr, col := collCancelSLAPopulateTextV2Collection(t)

	t.Run("pre_canceled", func(t *testing.T) {
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		start := time.Now()
		_, err := col.MaintainTextIndexes(canceledCtx, TextIndexMaintenanceOptions{Force: true})
		elapsed := time.Since(start)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Collection.MaintainTextIndexes(pre-canceled) err=%v want context.Canceled", err)
		}
		if elapsed >= collCancelSLABudget {
			t.Fatalf("Collection.MaintainTextIndexes(pre-canceled) took %v >= SLA %v", elapsed, collCancelSLABudget)
		}

		start = time.Now()
		_, err = mgr.MaintainTextIndexes(canceledCtx, TextIndexMaintenanceOptions{Force: true})
		elapsed = time.Since(start)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CollectionManager.MaintainTextIndexes(pre-canceled) err=%v want context.Canceled", err)
		}
		if elapsed >= collCancelSLABudget {
			t.Fatalf("CollectionManager.MaintainTextIndexes(pre-canceled) took %v >= SLA %v", elapsed, collCancelSLABudget)
		}

		start = time.Now()
		_, err = col.textIndexStorageStatsForMaintenanceContext(canceledCtx, "lexical")
		elapsed = time.Since(start)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("textIndexStorageStatsForMaintenanceContext(pre-canceled) err=%v want context.Canceled", err)
		}
		if elapsed >= collCancelSLABudget {
			t.Fatalf("textIndexStorageStatsForMaintenanceContext(pre-canceled) took %v >= SLA %v", elapsed, collCancelSLABudget)
		}
	})

	t.Run("mid_flight_canceled_collection_maintain", func(t *testing.T) {
		// Trigger cancellation after 64 ctx checks so entry checks pass and
		// cancellation fires genuinely mid-flight inside text_v2 inspection /
		// rewrite planning.
		midCtx, cancel := collCancelSLANewMidFlightContext(context.Background(), 64)
		defer cancel()

		_, err := col.MaintainTextIndexes(midCtx, TextIndexMaintenanceOptions{Force: true})
		abortElapsed := midCtx.cancelDuration()
		if !midCtx.canceled.Load() {
			t.Fatalf("mid-flight cancel never triggered (checks=%d); Maintenance returned err=%v", midCtx.checks.Load(), err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Collection.MaintainTextIndexes(mid-flight cancel) err=%v want context.Canceled", err)
		}
		if abortElapsed >= collCancelSLABudget {
			t.Fatalf("Collection.MaintainTextIndexes(mid-flight cancel) abort took %v >= SLA %v", abortElapsed, collCancelSLABudget)
		}
		t.Logf("Collection.MaintainTextIndexes mid-flight cancel aborted in %v (checks=%d)", abortElapsed, midCtx.checks.Load())
	})

	t.Run("mid_flight_canceled_manager_maintain", func(t *testing.T) {
		midCtx, cancel := collCancelSLANewMidFlightContext(context.Background(), 64)
		defer cancel()

		_, err := mgr.MaintainTextIndexes(midCtx, TextIndexMaintenanceOptions{Force: true})
		abortElapsed := midCtx.cancelDuration()
		if !midCtx.canceled.Load() {
			t.Fatalf("mid-flight cancel never triggered (checks=%d); Manager Maintenance returned err=%v", midCtx.checks.Load(), err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CollectionManager.MaintainTextIndexes(mid-flight cancel) err=%v want context.Canceled", err)
		}
		if abortElapsed >= collCancelSLABudget {
			t.Fatalf("CollectionManager.MaintainTextIndexes(mid-flight cancel) abort took %v >= SLA %v", abortElapsed, collCancelSLABudget)
		}
		t.Logf("CollectionManager.MaintainTextIndexes mid-flight cancel aborted in %v (checks=%d)", abortElapsed, midCtx.checks.Load())
	})

	t.Run("mid_flight_canceled_inspect_text_v2_root", func(t *testing.T) {
		// inspectTextV2RootContext checks ctx.Err() on entry and every 256
		// scanned entries across the text_v2 roots; canceling on check #4
		// fires inside an active root scan.
		midCtx, cancel := collCancelSLANewMidFlightContext(context.Background(), 4)
		defer cancel()

		_, err := col.textIndexStorageStatsForMaintenanceContext(midCtx, "lexical")
		abortElapsed := midCtx.cancelDuration()
		if !midCtx.canceled.Load() {
			t.Fatalf("mid-flight cancel never triggered inside inspectTextV2RootContext (checks=%d); err=%v", midCtx.checks.Load(), err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("inspectTextV2RootContext(mid-flight cancel) err=%v want context.Canceled", err)
		}
		if abortElapsed >= collCancelSLABudget {
			t.Fatalf("inspectTextV2RootContext(mid-flight cancel) abort took %v >= SLA %v", abortElapsed, collCancelSLABudget)
		}
		t.Logf("inspectTextV2RootContext mid-flight cancel aborted in %v (checks=%d)", abortElapsed, midCtx.checks.Load())
	})
}
