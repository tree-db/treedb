package commitlog

import (
	"testing"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// go-dst-kit's Scheduler.Shutdown intentionally leaves killed, crashed, or
	// never-started simulated task goroutines permanently parked in awaitBaton
	// so deferred functions never run after a simulated power loss or kill
	// (go-dst-kit/internal/sched/sched.go:3499-3506).
	goleak.VerifyTestMain(m,
		goleak.IgnoreTopFunction("github.com/prince776/go-dst-kit/internal/sched.(*Task).awaitBaton"),
	)
}
