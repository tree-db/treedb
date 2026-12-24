package caching

import (
	"testing"

	"go.uber.org/goleak"
)

// sharedLoop appears in the stacks of the memtable package's documented
// process-global fallback indexer; see TreeDB/internal/memtable/leak_test.go.
// Owned indexers created via NewHashSortedIndexer still report on any leak.
// go-dst-kit's Scheduler.Shutdown intentionally leaves killed, crashed, or
// never-started simulated task goroutines permanently parked in awaitBaton
// so deferred functions never run after a simulated power loss or kill
// (go-dst-kit/internal/sched/sched.go:3499-3506).
func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		goleak.IgnoreAnyFunction("treedb.dev/internal/memtable.(*HashSortedIndexer).sharedLoop"),
		goleak.IgnoreTopFunction("github.com/prince776/go-dst-kit/internal/sched.(*Task).awaitBaton"),
	)
}
