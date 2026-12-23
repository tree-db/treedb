package kv

import (
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestBgIndexVacuumDiagnosticsFields(t *testing.T) {
	w := &bgIndexVacuumWorker{}
	if got := w.noDebtReason(backenddb.IndexVacuumTriggerReport{
		FreelistReclaimableValid:    true,
		FreelistReclaimablePages:    58,
		FreelistReclaimableRatioPPM: 250_000,
	}); got != "freelist_below_min_pages" {
		t.Fatalf("noDebtReason(58/25%%)=%q want freelist_below_min_pages", got)
	}
	if got := w.noDebtReason(backenddb.IndexVacuumTriggerReport{
		FreelistReclaimableValid:    true,
		FreelistReclaimablePages:    100,
		FreelistReclaimableRatioPPM: 100_000,
	}); got != "freelist_below_ratio" {
		t.Fatalf("noDebtReason(100/10%%)=%q want freelist_below_ratio", got)
	}
	if got := w.noDebtReason(backenddb.IndexVacuumTriggerReport{}); got != backgroundIndexVacuumDebtReasonNone {
		t.Fatalf("noDebtReason(empty)=%q want %q", got, backgroundIndexVacuumDebtReasonNone)
	}

	w.lastSkipReason.Store("backlog")
	w.lastNoDebtReason.Store("freelist_below_min_pages")
	w.lastTotalPages.Store(232)
	w.unsupported.Store(true)
	w.permanentFailureActive.Store(true)
	w.consecutiveRetryFailures.Store(3)

	out := map[string]string{}
	bgIndexVacuumStatsInto(out, w, "idle")
	want := map[string]string{
		"treedb.bg_vacuum.last_skip_reason":           "backlog",
		"treedb.bg_vacuum.last_no_debt_reason":        "freelist_below_min_pages",
		"treedb.bg_vacuum.last_total_pages":           "232",
		"treedb.bg_vacuum.unsupported":                "true",
		"treedb.bg_vacuum.permanent_failure_active":   "true",
		"treedb.bg_vacuum.retry_consecutive_failures": "3",
	}
	for k, v := range want {
		if out[k] != v {
			t.Fatalf("%s=%q want %q", k, out[k], v)
		}
	}
}
